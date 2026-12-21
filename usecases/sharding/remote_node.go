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

package sharding

import (
	"context"
	"fmt"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/objectcount"
	"github.com/weaviate/weaviate/usecases/cluster"
)

type RemoteNodeClient interface {
	GetNodeStatus(ctx context.Context, hostName, className, shardName, output string, schemaVersion uint64) (*models.NodeStatus, error)
	GetStatistics(ctx context.Context, hostName string) (*models.Statistics, error)
	GetObjectCounts(ctx context.Context, hostName string, req objectcount.Request) (objectcount.Response, error)
	GetObjectCountTotal(ctx context.Context, hostName string, req objectcount.TotalRequest) (objectcount.Total, error)
}

type RemoteNode struct {
	client       RemoteNodeClient
	nodeResolver cluster.HostnameResolver
}

func NewRemoteNode(nodeResolver cluster.HostnameResolver, client RemoteNodeClient) *RemoteNode {
	return &RemoteNode{
		client:       client,
		nodeResolver: nodeResolver,
	}
}

func (rn *RemoteNode) GetNodeStatus(ctx context.Context, nodeName, className, shardName, output string, schemaVersion uint64) (*models.NodeStatus, error) {
	host, ok := rn.nodeResolver.NodeHostname(nodeName)
	if !ok {
		return nil, fmt.Errorf("resolve node name %q to host", nodeName)
	}
	return rn.client.GetNodeStatus(ctx, host, className, shardName, output, schemaVersion)
}

func (rn *RemoteNode) GetStatistics(ctx context.Context, nodeName string) (*models.Statistics, error) {
	host, ok := rn.nodeResolver.NodeHostname(nodeName)
	if !ok {
		return nil, fmt.Errorf("resolve node name %q to host", nodeName)
	}
	return rn.client.GetStatistics(ctx, host)
}

func (rn *RemoteNode) GetObjectCounts(ctx context.Context, nodeName string, req objectcount.Request) (objectcount.Response, error) {
	host, ok := rn.nodeResolver.NodeHostname(nodeName)
	if !ok {
		return nil, fmt.Errorf("resolve node name %q to host", nodeName)
	}
	return rn.client.GetObjectCounts(ctx, host, req)
}

func (rn *RemoteNode) GetObjectCountTotal(ctx context.Context, nodeName string, req objectcount.TotalRequest) (objectcount.Total, error) {
	host, ok := rn.nodeResolver.NodeHostname(nodeName)
	if !ok {
		return objectcount.Total{}, fmt.Errorf("resolve node name %q to host", nodeName)
	}
	return rn.client.GetObjectCountTotal(ctx, host, req)
}
