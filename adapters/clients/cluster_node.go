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

package clients

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strconv"

	replicationTypes "github.com/weaviate/weaviate/cluster/replication/types"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/objectcount"
	"github.com/weaviate/weaviate/usecases/replica"
)

type RemoteNode struct {
	client *http.Client
}

func NewRemoteNode(httpClient *http.Client) *RemoteNode {
	return &RemoteNode{client: httpClient}
}

func (c *RemoteNode) GetNodeStatus(ctx context.Context, hostName, className, shardName, output string, schemaVersion uint64) (*models.NodeStatus, error) {
	p := "/nodes/status"
	if className != "" {
		p = path.Join(p, className)
	}
	method := http.MethodGet
	params := url.Values{
		"output":                 []string{output},
		replica.SchemaVersionKey: []string{strconv.FormatUint(schemaVersion, 10)},
	}
	if shardName != "" {
		params.Add("shard", shardName)
	}
	url := url.URL{Scheme: "http", Host: hostName, Path: p, RawQuery: params.Encode()}

	req, err := http.NewRequestWithContext(ctx, method, url.String(), nil)
	if err != nil {
		return nil, enterrors.NewErrOpenHttpRequest(err)
	}

	res, err := c.client.Do(req)
	if err != nil {
		return nil, enterrors.NewErrSendHttpRequest(err)
	}

	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusOK {
		return nil, enterrors.NewErrUnexpectedStatusCode(res.StatusCode, body)
	}

	var nodeStatus models.NodeStatus
	err = json.Unmarshal(body, &nodeStatus)
	if err != nil {
		return nil, enterrors.NewErrUnmarshalBody(err)
	}

	return &nodeStatus, nil
}

func (c *RemoteNode) GetStatistics(ctx context.Context, hostName string) (*models.Statistics, error) {
	p := "/nodes/statistics"
	method := http.MethodGet
	url := url.URL{Scheme: "http", Host: hostName, Path: p}

	req, err := http.NewRequestWithContext(ctx, method, url.String(), nil)
	if err != nil {
		return nil, enterrors.NewErrOpenHttpRequest(err)
	}

	res, err := c.client.Do(req)
	if err != nil {
		return nil, enterrors.NewErrSendHttpRequest(err)
	}

	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusOK {
		return nil, enterrors.NewErrUnexpectedStatusCode(res.StatusCode, body)
	}

	var statistics models.Statistics
	err = json.Unmarshal(body, &statistics)
	if err != nil {
		return nil, enterrors.NewErrUnmarshalBody(err)
	}

	return &statistics, nil
}

// GetRebalanceDraft reads the node's resources and the shard sizes of its draft for task taskID at version.
func (c *RemoteNode) GetRebalanceDraft(ctx context.Context, hostName, taskID string, version uint64) (replicationTypes.RebalanceNodeMeasurement, error) {
	p := "/replication/rebalance/measurement"
	method := http.MethodGet
	params := url.Values{"draftTask": []string{taskID}, "draftVersion": []string{strconv.FormatUint(version, 10)}}
	url := url.URL{Scheme: "http", Host: hostName, Path: p, RawQuery: params.Encode()}

	req, err := http.NewRequestWithContext(ctx, method, url.String(), nil)
	if err != nil {
		return replicationTypes.RebalanceNodeMeasurement{}, enterrors.NewErrOpenHttpRequest(err)
	}

	res, err := c.client.Do(req)
	if err != nil {
		return replicationTypes.RebalanceNodeMeasurement{}, enterrors.NewErrSendHttpRequest(err)
	}

	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return replicationTypes.RebalanceNodeMeasurement{}, err
	}
	if res.StatusCode != http.StatusOK {
		return replicationTypes.RebalanceNodeMeasurement{}, enterrors.NewErrUnexpectedStatusCode(res.StatusCode, body)
	}

	var measurement replicationTypes.RebalanceNodeMeasurement
	if err := json.Unmarshal(body, &measurement); err != nil {
		return replicationTypes.RebalanceNodeMeasurement{}, enterrors.NewErrUnmarshalBody(err)
	}

	return measurement, nil
}

// GetObjectCounts pulls hostName's counts of the shards req.Owner owns.
func (c *RemoteNode) GetObjectCounts(ctx context.Context, hostName string, req objectcount.Request) (objectcount.Response, error) {
	var resp objectcount.Response
	err := c.postObjectCount(ctx, hostName, objectcount.Path, req, &resp)
	return resp, err
}

// GetObjectCountTotal asks hostName for its total of a collection.
func (c *RemoteNode) GetObjectCountTotal(ctx context.Context, hostName string, req objectcount.TotalRequest) (objectcount.Total, error) {
	var total objectcount.Total
	err := c.postObjectCount(ctx, hostName, objectcount.TotalPath, req, &total)
	return total, err
}

func (c *RemoteNode) postObjectCount(ctx context.Context, hostName, path string, req, resp any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("marshal object count request: %w", err)
	}
	u := url.URL{Scheme: "http", Host: hostName, Path: path}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		return enterrors.NewErrOpenHttpRequest(err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	res, err := c.client.Do(httpReq)
	if err != nil {
		return enterrors.NewErrSendHttpRequest(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(res.Body)
		return enterrors.NewErrUnexpectedStatusCode(res.StatusCode, msg)
	}
	if err := json.NewDecoder(res.Body).Decode(resp); err != nil {
		return enterrors.NewErrUnmarshalBody(err)
	}
	return nil
}
