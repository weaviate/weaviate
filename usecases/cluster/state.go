//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package cluster

import (
	"encoding/json"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/hashicorp/memberlist"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/cluster/utils"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/version"
	"github.com/weaviate/weaviate/usecases/build"
	"github.com/weaviate/weaviate/usecases/config/runtime"
)

var (
	joinInitialInterval = time.Second
	joinTimeout         = 60 * time.Second
)

// NodeResolver provides read-only access to cluster nodes and their addresses.
type NodeResolver interface {
	// NodeCount returns the current number of nodes in the cluster.
	NodeCount() int
	// AllHostnames returns the hostnames of all known cluster nodes.
	AllHostnames() []string
	// NodeAddress resolves node id into an ip address without the port.
	NodeAddress(id string) string
	// NodeHostname resolves a node id into an ip address with internal cluster api port.
	NodeHostname(nodeName string) (string, bool)
	// AllOtherClusterMembers returns all cluster members discovered via memberlist with their addresses.
	// This is useful for bootstrap when the join config is incomplete.
	AllOtherClusterMembers(port int) map[string]string
}

// NodeSelector builds on NodeResolver and adds selection, health and lifecycle operations.
// It is used to select a portion of the available nodes in memberlist.
type NodeSelector interface {
	NodeResolver

	// NodeGRPCPort returns the gRPC port for a specific node id.
	NodeGRPCPort(id string) (int, error)
	// StorageCandidates returns list of storage nodes (names)
	// sorted by the free amount of disk space in descending order.
	StorageCandidates() []string
	// NonStorageNodes return nodes from member list which
	// they are configured not to be voter only.
	NonStorageNodes() []string
	// SortCandidates sorts passed node names by the
	// free amount of disk space in descending order.
	SortCandidates(nodes []string) []string
	// ClusterHealthScore returns an aggregate health score for the cluster.
	ClusterHealthScore() int
	// LocalName returns the local node name.
	LocalName() string
	// Leave marks the node as leaving the cluster (still visible but shutting down).
	Leave() error
	// Shutdown is called when leaving the cluster gracefully and shutting down the memberlist instance.
	Shutdown() error
}

type State struct {
	config Config
	// memberlist methods are thread safe
	// see https://github.com/hashicorp/memberlist/blob/master/memberlist.go#L502-L503

	list                 *memberlist.Memberlist
	nonStorageNodes      map[string]struct{}
	delegate             delegate
	members              memberView
	maintenanceNodesLock sync.RWMutex
}

// memberInfo is one member's connection fields, copied inside an event callback.
type memberInfo struct {
	addr       string
	gossipPort uint16
	meta       NodeMetadata
	metaOK     bool
	hostAddr   string // host:dataPort, precomputed so resolver reads stay allocation-free
	version    version.Version
}

// memberView mirrors the live member set: Members() Node fields race in-place alive updates.
type memberView struct {
	sync.RWMutex
	byName map[string]memberInfo
}

func (v *memberView) record(node *memberlist.Node) (metaOK bool) {
	info := memberInfo{addr: node.Addr.String(), gossipPort: node.Port}
	if len(node.Meta) > 0 && json.Unmarshal(node.Meta, &info.meta) == nil {
		info.metaOK = true
		info.version = version.Parse(info.meta.Version)
	}
	info.hostAddr = net.JoinHostPort(info.addr, strconv.Itoa(info.dataPort()))
	v.Lock()
	defer v.Unlock()
	if v.byName == nil {
		v.byName = make(map[string]memberInfo)
	}
	v.byName[node.Name] = info
	return info.metaOK
}

func (v *memberView) remove(name string) {
	v.Lock()
	defer v.Unlock()
	delete(v.byName, name)
}

func (v *memberView) get(name string) (memberInfo, bool) {
	v.RLock()
	defer v.RUnlock()
	info, ok := v.byName[name]
	return info, ok
}

func (v *memberView) snapshot() map[string]memberInfo {
	v.RLock()
	defer v.RUnlock()
	out := make(map[string]memberInfo, len(v.byName))
	for name, info := range v.byName {
		out[name] = info
	}
	return out
}

// dataPort falls back to gossip+1 when a member published no parseable metadata.
func (info memberInfo) dataPort() int {
	if info.metaOK {
		return info.meta.RestPort
	}
	return int(info.gossipPort) + 1
}

type Config struct {
	Hostname                string     `json:"hostname" yaml:"hostname"`
	GossipBindPort          int        `json:"gossipBindPort" yaml:"gossipBindPort"`
	DataBindPort            int        `json:"dataBindPort" yaml:"dataBindPort"`
	Join                    string     `json:"join" yaml:"join"`
	IgnoreStartupSchemaSync bool       `json:"ignoreStartupSchemaSync" yaml:"ignoreStartupSchemaSync"`
	SkipSchemaSyncRepair    bool       `json:"skipSchemaSyncRepair" yaml:"skipSchemaSyncRepair"`
	AuthConfig              AuthConfig `json:"auth" yaml:"auth"`
	AdvertiseAddr           string     `json:"advertiseAddr" yaml:"advertiseAddr"`
	BindAddr                string     `json:"bindAddr" yaml:"bindAddr"`
	AdvertisePort           int        `json:"advertisePort" yaml:"advertisePort"`
	// MemberlistFastFailureDetection mostly for testing purpose, it will make memberlist sensitive and detect
	// failures (down nodes) faster.
	MemberlistFastFailureDetection bool `json:"memberlistFastFailureDetection" yaml:"memberlistFastFailureDetection"`
	// LocalHost flag enables running a multi-node setup with the same localhost and different ports
	Localhost bool `json:"localhost" yaml:"localhost"`
	// MaintenanceNodes is experimental. You should not use this directly, but should use the
	// public methods on the State struct. This is a list of nodes (by Hostname) that are in
	// maintenance mode (eg return a 418 for all data requests). We use a list here instead of a
	// bool because it allows us to set the same config/env vars on all nodes to put a subset of
	// them in maintenance mode. In addition, we may want to have the cluster nodes not in
	// maintenance mode be aware of which nodes are in maintenance mode in the future.
	MaintenanceNodes []string `json:"maintenanceNodes" yaml:"maintenanceNodes"`
	// RaftBootstrapExpect is used to detect split-brain scenarios and attempt to rejoin the cluster
	// TODO-RAFT-DB-63 : shall be removed once NodeAddress() is moved under raft cluster package
	RaftBootstrapExpect int
	// RaftBootstrapTimeout bounds the startup join retry; mirrors RAFT_BOOTSTRAP_TIMEOUT.
	RaftBootstrapTimeout time.Duration
}

type AuthConfig struct {
	BasicAuth BasicAuth `json:"basic" yaml:"basic"`
}

type BasicAuth struct {
	Username string `json:"username" yaml:"username"`
	Password string `json:"password" yaml:"password"`
	// With SendOnly true, a node sends its credentials on outgoing cluster
	// requests but does not check them on incoming ones. The runtime overrides
	// key cluster_basic_auth_send_only sets it. It is read on every request, so
	// basic auth can be turned on with one rolling restart and a config edit.
	SendOnly *runtime.DynamicValue[bool] `json:"sendOnly" yaml:"sendOnly"`
}

// Enabled reports whether credentials are configured, and so whether they are
// sent on outgoing cluster requests.
func (ba BasicAuth) Enabled() bool {
	return ba.Username != "" || ba.Password != ""
}

// VerifyEnabled reports whether incoming cluster requests must carry valid credentials.
func (ba BasicAuth) VerifyEnabled() bool {
	return ba.Enabled() && !ba.SendOnly.Get()
}

func Init(userConfig Config, raftTimeoutsMultiplier int, dataPath string, nonStorageNodes map[string]struct{}, logger logrus.FieldLogger) (_ *State, err error) {
	// Validate configuration first
	if err := validateClusterConfig(userConfig); err != nil {
		logger.Errorf("invalid cluster configuration: %v", err)
		return nil, errors.Wrap(err, "validate cluster config")
	}

	// Select appropriate memberlist configuration
	cfg := selectMemberlistConfig(userConfig)

	// Configure basic settings
	cfg.LogOutput = newLogParser(logger)
	cfg.Name = userConfig.Hostname

	// Configure addresses
	if err := configureMemberlistAddresses(cfg, userConfig); err != nil {
		logger.Errorf("failed to configure memberlist addresses: %v", err)
		return nil, errors.Wrap(err, "configure memberlist addresses")
	}

	// Configure ports
	configureMemberlistPorts(cfg, userConfig)

	// Configure additional settings
	configureMemberlistSettings(cfg, userConfig, raftTimeoutsMultiplier)

	// Create state
	state := State{
		config:          userConfig,
		nonStorageNodes: nonStorageNodes,
		delegate: delegate{
			Name:     cfg.Name,
			dataPath: dataPath,
			log:      logger,
			metadata: NodeMetadata{
				RestPort: userConfig.DataBindPort,
				GrpcPort: userConfig.DataBindPort,
				Version:  build.Version,
			},
		},
	}

	// Initialize delegate
	if err := state.delegate.init(diskSpace); err != nil {
		logger.WithField("action", "init_state.delegate_init").Errorf("delegate init failed: %v", err)
		return nil, errors.Wrap(err, "delegate init")
	}

	// Set delegate and events
	cfg.Delegate = &state.delegate
	cfg.Events = events{d: &state.delegate, view: &state.members}

	// Log configuration details
	logger.WithFields(logrus.Fields{
		"action":          "memberlist_config",
		"hostname":        userConfig.Hostname,
		"bind_addr":       cfg.BindAddr,
		"bind_port":       cfg.BindPort,
		"advertise_addr":  cfg.AdvertiseAddr,
		"advertise_port":  cfg.AdvertisePort,
		"config_type":     getConfigType(userConfig),
		"tcp_timeout":     cfg.TCPTimeout,
		"raft_multiplier": raftTimeoutsMultiplier,
	}).Info("memberlist configuration")

	// Create memberlist
	if state.list, err = memberlist.Create(cfg); err != nil {
		logger.WithFields(logrus.Fields{
			"action":         "memberlist_init",
			"hostname":       userConfig.Hostname,
			"bind_addr":      cfg.BindAddr,
			"bind_port":      cfg.BindPort,
			"advertise_addr": cfg.AdvertiseAddr,
			"advertise_port": cfg.AdvertisePort,
			"config_type":    getConfigType(userConfig),
		}).Errorf("memberlist not created: %v", err)
		return nil, errors.Wrap(err, "create memberlist")
	}

	// memberlist.Create has bound the gossip sockets. Any error from here on
	// returns a nil State, so no caller is left with a handle to close them
	defer func() {
		if err == nil {
			return
		}
		if shutdownErr := state.list.Shutdown(); shutdownErr != nil {
			logger.WithField("action", "memberlist_init").
				Warnf("memberlist shutdown after failed init: %v", shutdownErr)
		}
	}()

	var joinAddr []string
	if userConfig.Join != "" {
		joinAddr = strings.Split(userConfig.Join, ",")
	}

	if len(joinAddr) > 0 {
		timeout := userConfig.RaftBootstrapTimeout
		if timeout <= 0 {
			timeout = joinTimeout
		}
		joinHost := extractHost(joinAddr[0])
		if _, err := net.LookupIP(joinHost); err != nil {
			logger.WithFields(logrus.Fields{
				"action":          "cluster_attempt_join",
				"remote_hostname": joinAddr[0],
			}).Warnf("specified hostname to join cluster cannot be resolved. This is fine "+
				"if this is the first node of a new cluster, but problematic otherwise: %v", err)
		} else if err := backoff.Retry(func() error {
			// Retry for every seed: even a single node can be racing DNS after a
			// reschedule, where the join target briefly points at a dead pod IP.
			_, err := state.list.Join(joinAddr)
			return err
		}, utils.NewExponentialBackoff(joinInitialInterval, timeout)); err != nil {
			entry := logger.WithFields(logrus.Fields{
				"action":          "memberlist_init",
				"remote_hostname": joinAddr,
			})
			if userConfig.RaftBootstrapExpect <= 1 {
				entry.Warnf("memberlist join not successful, continuing as single-node cluster: %v", err)
			} else {
				entry.Warnf("memberlist join not successful, periodic rejoin will retry: %v", err)
			}
		}
	}

	// Start periodic rejoin if we have join addresses and an expected cluster size.
	// This handles the case where a node gets network-isolated long enough for
	// memberlist to purge all knowledge of it (and vice versa). Without periodic
	// rejoin, such a node can never re-discover the cluster because memberlist only
	// calls Join() once at startup.
	if len(joinAddr) > 0 && userConfig.RaftBootstrapExpect > 1 {
		enterrors.GoWrapper(func() {
			state.periodicRejoin(cfg.PushPullInterval, joinAddr, userConfig.RaftBootstrapExpect, logger)
		}, logger)
	}

	return &state, nil
}

// Hostnames for all live members, except self. Use AllHostnames to include
// self, prefixes the data port.
func (s *State) Hostnames() []string {
	view := s.members.snapshot()
	out := make([]string, 0, len(view))
	for name, info := range view {
		if name == s.LocalName() {
			continue
		}
		out = append(out, info.hostAddr)
	}
	return out
}

// AllHostnames for live members, including self.
func (s *State) AllHostnames() []string {
	if s.list == nil {
		return []string{}
	}

	view := s.members.snapshot()
	out := make([]string, 0, len(view))
	for _, info := range view {
		out = append(out, info.hostAddr)
	}
	return out
}

// All node names (not their hostnames!) for live members, including self.
func (s *State) AllNames() []string {
	if s.list == nil {
		return []string{}
	}
	mem := s.list.Members()
	out := make([]string, len(mem))

	for i, m := range mem {
		out[i] = m.Name
	}

	return out
}

// StorageNodes returns all nodes except non storage nodes
func (s *State) storageNodes() []string {
	if len(s.nonStorageNodes) == 0 {
		return s.AllNames()
	}

	members := s.list.Members()
	out := make([]string, len(members))
	n := 0
	for _, m := range members {
		name := m.Name
		if _, ok := s.nonStorageNodes[name]; !ok {
			out[n] = m.Name
			n++
		}
	}

	return out[:n]
}

// StorageCandidates returns list of storage nodes (names)
// sorted by the free amount of disk space in descending order
func (s *State) StorageCandidates() []string {
	return s.delegate.sortCandidates(s.storageNodes())
}

// NonStorageNodes return nodes from member list which
// they are configured not to be voter only
func (s *State) NonStorageNodes() []string {
	nonStorage := []string{}
	for name := range s.nonStorageNodes {
		nonStorage = append(nonStorage, name)
	}

	return nonStorage
}

// SortCandidates Sort passed nodes names by the
// free amount of disk space in descending order
func (s *State) SortCandidates(nodes []string) []string {
	return s.delegate.sortCandidates(nodes)
}

// All node names (not their hostnames!) for live members, including self.
func (s *State) NodeCount() int {
	return s.list.NumMembers()
}

// LocalName() return local node name
func (s *State) LocalName() string {
	return s.config.Hostname
}

// LocalAddr() returns local address
func (s *State) LocalAddr() string {
	if s.config.AdvertiseAddr != "" {
		return s.config.AdvertiseAddr
	}
	if info, ok := s.members.get(s.LocalName()); ok {
		return info.addr
	}
	return s.list.LocalNode().Addr.String()
}

func (s *State) LocalBindAddr() string {
	if s.config.BindAddr == "" {
		return s.LocalAddr()
	}
	return s.config.BindAddr
}

func (s *State) ClusterHealthScore() int {
	return s.list.GetHealthScore()
}

func (s *State) NodeHostname(nodeName string) (string, bool) {
	info, ok := s.members.get(nodeName)
	if !ok {
		return "", false
	}
	return info.hostAddr, true
}

// extractHost extracts the host portion from an address string,
// correctly handling IPv6 bracket notation (e.g., "[2001:db8::1]:7946" → "2001:db8::1").
// Falls back to the original string if it doesn't contain a port.
func extractHost(addr string) string {
	if h, _, err := net.SplitHostPort(addr); err == nil {
		return h
	}
	return addr
}

// NodeAddress resolves a node name to its IP address without the port.
// TODO-RAFT-DB-63 : shall be replaced by Members() which returns members in the list
func (s *State) NodeAddress(id string) string {
	addr, ok := s.NodeHostname(id)
	if !ok {
		return ""
	}

	return extractHost(addr)
}

// AllOtherClusterMembers returns all cluster members discovered via memberlist with their raft addresses
// This is useful for bootstrap when the join config is incomplete
func (s *State) AllOtherClusterMembers(port int) map[string]string {
	if s.list == nil {
		return map[string]string{}
	}

	view := s.members.snapshot()
	result := make(map[string]string, len(view))
	for name, info := range view {
		if name == s.LocalName() {
			continue
		}
		result[name] = net.JoinHostPort(info.addr, fmt.Sprintf("%d", port))
	}
	return result
}

// Leave marks the node as leaving the cluster (still visible but shutting down)
func (s *State) Leave() error {
	if s.list == nil {
		return fmt.Errorf("memberlist not initialized")
	}

	s.delegate.log.Info("marking node as gracefully leaving...")

	if err := s.list.Leave(5 * time.Second); err != nil {
		return fmt.Errorf("failed to leave memberlist: %w", err)
	}

	s.delegate.log.Info("successfully marked as leaving in memberlist")
	return nil
}

// Shutdown called when leaves the cluster gracefully and shuts down the memberlist instance
func (s *State) Shutdown() error {
	if s.list == nil {
		return fmt.Errorf("memberlist not initialized")
	}

	return s.list.Shutdown()
}

func (s *State) NodeGRPCPort(nodeID string) (int, error) {
	info, ok := s.members.get(nodeID)
	if !ok {
		return 0, fmt.Errorf("node not found: %s", nodeID)
	}
	return info.dataPort(), nil
}

func (s *State) SchemaSyncIgnored() bool {
	return s.config.IgnoreStartupSchemaSync
}

func (s *State) SkipSchemaRepair() bool {
	return s.config.SkipSchemaSyncRepair
}

func (s *State) NodeInfo(node string) (NodeInfo, bool) {
	return s.delegate.get(node)
}

// MaintenanceModeEnabledForLocalhost is experimental, may be removed/changed. It returns true if this node is in
// maintenance mode (which means it should return an error for all data requests).
func (s *State) MaintenanceModeEnabledForLocalhost() bool {
	return s.nodeInMaintenanceMode(s.config.Hostname)
}

// SetMaintenanceModeForLocalhost is experimental, may be removed/changed. Enables/disables maintenance
// mode for this node.
func (s *State) SetMaintenanceModeForLocalhost(enabled bool) {
	s.setMaintenanceModeForNode(s.config.Hostname, enabled)
}

func (s *State) setMaintenanceModeForNode(node string, enabled bool) {
	s.maintenanceNodesLock.Lock()
	defer s.maintenanceNodesLock.Unlock()

	if s.config.MaintenanceNodes == nil {
		s.config.MaintenanceNodes = []string{}
	}
	if !enabled {
		// we're disabling maintenance mode, remove the node from the list
		for i, enabledNode := range s.config.MaintenanceNodes {
			if enabledNode == node {
				s.config.MaintenanceNodes = append(s.config.MaintenanceNodes[:i], s.config.MaintenanceNodes[i+1:]...)
			}
		}
		return
	}
	if !slices.Contains(s.config.MaintenanceNodes, node) {
		// we're enabling maintenance mode, add the node to the list
		s.config.MaintenanceNodes = append(s.config.MaintenanceNodes, node)
		return
	}
}

func (s *State) nodeInMaintenanceMode(node string) bool {
	s.maintenanceNodesLock.RLock()
	defer s.maintenanceNodesLock.RUnlock()

	return slices.Contains(s.config.MaintenanceNodes, node)
}

// periodicRejoin attempts to rejoin the cluster when the number of known
// members drops below the expected count. This handles the scenario where a
// network partition lasts long enough for memberlist to fully purge dead nodes
// (after GossipToTheDeadTime). Without this, the isolated node and the rest of
// the cluster lose all knowledge of each other and can never reconnect because
// memberlist only calls Join() at startup.
func (s *State) periodicRejoin(pushPullInterval time.Duration, joinAddr []string, expectedNodes int, logger logrus.FieldLogger) {
	ticker := time.NewTicker(pushPullInterval)
	defer ticker.Stop()

	for range ticker.C {
		if s.list == nil {
			return
		}

		currentMembers := s.list.NumMembers()
		if currentMembers >= expectedNodes {
			continue
		}

		logger.WithFields(logrus.Fields{
			"action":           "periodic_rejoin",
			"current_members":  currentMembers,
			"expected_members": expectedNodes,
			"join_addresses":   joinAddr,
		}).Debug("member count below expected, attempting rejoin")

		n, err := s.list.Join(joinAddr)
		if err != nil {
			logger.WithFields(logrus.Fields{
				"action":         "periodic_rejoin",
				"join_addresses": joinAddr,
			}).Errorf("rejoin attempt failed (will retry): %v", err)
		} else if n > 0 {
			logger.WithFields(logrus.Fields{
				"action":         "periodic_rejoin",
				"nodes_joined":   n,
				"join_addresses": joinAddr,
			}).Debug("successfully rejoined cluster")
		}
	}
}

// validateClusterConfig validates the cluster configuration
func validateClusterConfig(userConfig Config) error {
	// Validate port ranges
	if userConfig.GossipBindPort != 0 && (userConfig.GossipBindPort < 1024 || userConfig.GossipBindPort > 65535) {
		return fmt.Errorf("invalid GossipBindPort: %d (must be between 1024-65535)", userConfig.GossipBindPort)
	}

	if userConfig.DataBindPort != 0 && (userConfig.DataBindPort < 1024 || userConfig.DataBindPort > 65535) {
		return fmt.Errorf("invalid DataBindPort: %d (must be between 1024-65535)", userConfig.DataBindPort)
	}

	if userConfig.AdvertisePort != 0 && (userConfig.AdvertisePort < 1024 || userConfig.AdvertisePort > 65535) {
		return fmt.Errorf("invalid AdvertisePort: %d (must be between 1024-65535)", userConfig.AdvertisePort)
	}

	// Validate IP addresses
	if userConfig.AdvertiseAddr != "" && net.ParseIP(userConfig.AdvertiseAddr) == nil {
		return fmt.Errorf("invalid AdvertiseAddr: %s (must be a valid IP address)", userConfig.AdvertiseAddr)
	}

	if userConfig.BindAddr != "" && net.ParseIP(userConfig.BindAddr) == nil {
		return fmt.Errorf("invalid BindAddr: %s (must be a valid IP address)", userConfig.BindAddr)
	}

	// Validate hostname
	if userConfig.Hostname == "" {
		return fmt.Errorf("hostname cannot be empty")
	}

	return nil
}

// selectMemberlistConfig selects the appropriate memberlist configuration based on environment
func selectMemberlistConfig(userConfig Config) *memberlist.Config {
	var cfg *memberlist.Config

	// Explicit selection based on environment
	if userConfig.Localhost {
		cfg = memberlist.DefaultLocalConfig()
	} else if userConfig.AdvertiseAddr != "" {
		cfg = memberlist.DefaultWANConfig()
	} else {
		cfg = memberlist.DefaultLANConfig()
	}

	return cfg
}

// configureMemberlistPorts handles port configuration with clear logic
func configureMemberlistPorts(cfg *memberlist.Config, userConfig Config) {
	// Set bind port first
	if userConfig.GossipBindPort != 0 {
		cfg.BindPort = userConfig.GossipBindPort
	}

	// Set advertise port
	if userConfig.AdvertisePort != 0 {
		cfg.AdvertisePort = userConfig.AdvertisePort
	} else if userConfig.AdvertiseAddr != "" && userConfig.GossipBindPort != 0 {
		// Only set to GossipBindPort if AdvertiseAddr is set but AdvertisePort is not
		// to avoid defaulting to memberlist port 7946
		cfg.AdvertisePort = userConfig.GossipBindPort
	}
}

// configureMemberlistAddresses handles address configuration with validation
func configureMemberlistAddresses(cfg *memberlist.Config, userConfig Config) error {
	// Set bind address
	if userConfig.BindAddr != "" {
		cfg.BindAddr = userConfig.BindAddr
	}

	// Set advertise address
	if userConfig.AdvertiseAddr != "" {
		cfg.AdvertiseAddr = userConfig.AdvertiseAddr
	}

	return nil
}

// configureMemberlistSettings applies additional memberlist settings
func configureMemberlistSettings(cfg *memberlist.Config, userConfig Config, raftTimeoutsMultiplier int) {
	// Set dead node reclaim time to 60 seconds by default
	cfg.DeadNodeReclaimTime = 60 * time.Second

	// Configure timeouts and failure detection
	if userConfig.MemberlistFastFailureDetection {
		cfg.SuspicionMult = 1
		cfg.DeadNodeReclaimTime = 1 * time.Second
	}

	// Set TCP timeout based on configuration type
	if userConfig.AdvertiseAddr != "" {
		// WAN config - use 30 seconds
		cfg.TCPTimeout = 30 * time.Second * time.Duration(raftTimeoutsMultiplier)
	} else {
		// LAN/Local config - use 10 seconds
		cfg.TCPTimeout = 10 * time.Second * time.Duration(raftTimeoutsMultiplier)
	}
}

// getConfigType returns a string describing the configuration type
func getConfigType(userConfig Config) string {
	if userConfig.Localhost {
		return "LOCAL"
	} else if userConfig.AdvertiseAddr != "" {
		return "WAN"
	}
	return "LAN"
}
