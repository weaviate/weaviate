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

package config

import (
	"context"
	"fmt"
	"os"
	"slices"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/moduletools"
	"github.com/weaviate/weaviate/usecases/modulecomponents"
	basesettings "github.com/weaviate/weaviate/usecases/modulecomponents/settings"
)

const (
	DefaultBaseURL = "https://inference.do-ai.run"
	DefaultModel   = "bge-reranker-v2-m3"
)

// ModelLister lists the model ids available on a DigitalOcean Serverless Inference endpoint.
type ModelLister interface {
	ListModels(ctx context.Context, baseURL, apiKey string, weaviateUUID string) ([]string, error)
}

// DefaultModelLister is registered by the clients package at init time.
var DefaultModelLister ModelLister

type classSettings struct {
	cfg                  moduletools.ClassConfig
	propertyValuesHelper basesettings.PropertyValuesHelper
}

func NewClassSettings(cfg moduletools.ClassConfig) *classSettings {
	return &classSettings{cfg: cfg, propertyValuesHelper: basesettings.NewPropertyValuesHelper("reranker-digitalocean")}
}

func (cs *classSettings) BaseURL() string {
	return cs.propertyValuesHelper.GetPropertyAsString(cs.cfg, "baseURL", DefaultBaseURL)
}

// Model returns the collection's model, else DIGITALOCEAN_RERANKER_DEFAULT_MODEL
// when set, else DefaultModel.
func (cs *classSettings) Model() string {
	defaultModel := DefaultModel
	if model := os.Getenv("DIGITALOCEAN_RERANKER_DEFAULT_MODEL"); model != "" {
		defaultModel = model
	}
	return cs.propertyValuesHelper.GetPropertyAsString(cs.cfg, "model", defaultModel)
}

func (cs *classSettings) apiKey() string {
	return os.Getenv("DIGITALOCEAN_APIKEY")
}

func (cs *classSettings) WeaviateUUID() string {
	return os.Getenv("VECTOR_DB_UUID")
}

// Validate checks the model against /v1/models only when DIGITALOCEAN_APIKEY is
// set and the server key may go to the baseURL host.
func (cs *classSettings) Validate(ctx context.Context, class *models.Class) error {
	if err := cs.propertyValuesHelper.ValidateBaseURL(cs.BaseURL()); err != nil {
		return err
	}

	lister := DefaultModelLister
	apiKey := cs.apiKey()
	if lister == nil || apiKey == "" {
		return nil
	}
	if !modulecomponents.ServerKeyMayReach(cs.BaseURL(), DefaultBaseURL) {
		// The server key may not go to this host, so the model is checked
		// when a request with the caller's own key reaches it.
		return nil
	}

	model := cs.Model()
	available, err := lister.ListModels(ctx, cs.BaseURL(), apiKey, cs.WeaviateUUID())
	if err != nil {
		return errors.Wrap(err, "list DigitalOcean models")
	}
	if !slices.Contains(available, model) {
		return fmt.Errorf("model %q is not available on the DigitalOcean Serverless Inference endpoint; available models: %v", model, available)
	}
	return nil
}
