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

package modules

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/pkg/errors"
	"github.com/weaviate/weaviate/entities/dto"
	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/entities/modelsext"
	"github.com/weaviate/weaviate/entities/modulecapabilities"
	"github.com/weaviate/weaviate/entities/schema"
)

// SetClassDefaults sets the module-specific defaults for the class itself, but
// also for each prop
func (p *Provider) SetClassDefaults(class *models.Class) {
	if modelsext.ClassHasLegacyVectorIndex(class) || len(class.VectorConfig) == 0 {
		p.setClassDefaults(class, class.Vectorizer, "", func(vectorizerConfig map[string]interface{}) {
			if class.ModuleConfig == nil {
				class.ModuleConfig = map[string]interface{}{}
			}
			class.ModuleConfig.(map[string]interface{})[class.Vectorizer] = vectorizerConfig
		})
	}

	for targetVector, vectorConfig := range class.VectorConfig {
		if moduleConfig, ok := vectorConfig.Vectorizer.(map[string]interface{}); ok && len(moduleConfig) == 1 {
			for vectorizer := range moduleConfig {
				p.setClassDefaults(class, vectorizer, targetVector, func(vectorizerConfig map[string]interface{}) {
					moduleConfig[vectorizer] = vectorizerConfig
				})
			}
		}
	}
}

func (p *Provider) setClassDefaults(class *models.Class, vectorizer string,
	targetVector string, storeFn func(vectorizerConfig map[string]interface{}),
) {
	if vectorizer == "none" {
		// the class does not use a vectorizer, nothing to do for us
		return
	}

	mod := p.GetByName(vectorizer)
	cc, ok := mod.(modulecapabilities.ClassConfigurator)
	if !ok {
		// the module exists, but is not a class configurator, nothing to do for us
		return
	}

	cfg := NewClassBasedModuleConfig(class, vectorizer, "", targetVector, &p.cfg)

	p.setPerClassConfigDefaults(cfg, cc, storeFn)
	for _, prop := range class.Properties {
		p.setSinglePropertyConfigDefaults(prop, vectorizer, cc)
	}
}

func (p *Provider) setPerClassConfigDefaults(cfg *ClassBasedModuleConfig,
	cc modulecapabilities.ClassConfigurator,
	storeFn func(vectorizerConfig map[string]interface{}),
) {
	modDefaults := cc.ClassConfigDefaults()
	userSpecified := cfg.Class()
	mergedConfig := map[string]interface{}{}

	for key, value := range modDefaults {
		mergedConfig[key] = value
	}
	for key, value := range userSpecified {
		mergedConfig[key] = value
	}

	if len(mergedConfig) > 0 {
		storeFn(mergedConfig)
	}
}

// SetSinglePropertyDefaults can be used when a property is added later, e.g.
// as part of merging in a ref prop after a class has already been created
func (p *Provider) SetSinglePropertyDefaults(class *models.Class,
	props ...*models.Property,
) {
	for _, prop := range props {
		if modelsext.ClassHasLegacyVectorIndex(class) || len(class.VectorConfig) == 0 {
			p.setSinglePropertyDefaults(prop, class.Vectorizer)
		}

		for _, vectorConfig := range class.VectorConfig {
			if moduleConfig, ok := vectorConfig.Vectorizer.(map[string]interface{}); ok && len(moduleConfig) == 1 {
				for vectorizer := range moduleConfig {
					p.setSinglePropertyDefaults(prop, vectorizer)
				}
			}
		}
	}
}

func (p *Provider) setSinglePropertyDefaults(prop *models.Property, vectorizer string) {
	if vectorizer == "none" {
		// the class does not use a vectorizer, nothing to do for us
		return
	}

	mod := p.GetByName(vectorizer)
	cc, ok := mod.(modulecapabilities.ClassConfigurator)
	if !ok {
		// the module exists, but is not a class configurator, nothing to do for us
		return
	}

	p.setSinglePropertyConfigDefaults(prop, vectorizer, cc)
}

func (p *Provider) setSinglePropertyConfigDefaults(prop *models.Property,
	vectorizer string, cc modulecapabilities.ClassConfigurator,
) {
	dt, _ := schema.GetValueDataTypeFromString(prop.DataType[0])
	modDefaults := cc.PropertyConfigDefaults(dt)
	userSpecified := map[string]interface{}{}
	mergedConfig := map[string]interface{}{}

	if prop.ModuleConfig != nil {
		if vectorizerConfig, ok := prop.ModuleConfig.(map[string]interface{})[vectorizer]; ok {
			if mcvm, ok := vectorizerConfig.(map[string]interface{}); ok {
				userSpecified = mcvm
			}
		}
	}

	for key, value := range modDefaults {
		mergedConfig[key] = value
	}
	for key, value := range userSpecified {
		mergedConfig[key] = value
	}

	if len(mergedConfig) > 0 {
		if prop.ModuleConfig == nil {
			prop.ModuleConfig = map[string]interface{}{}
		}
		prop.ModuleConfig.(map[string]interface{})[vectorizer] = mergedConfig
	}
}

func (p *Provider) ValidateClass(ctx context.Context, class *models.Class) error {
	switch len(class.VectorConfig) {
	case 0:
		// legacy configuration
		if class.Vectorizer == "none" {
			return p.validateEnabledNonVectorizers(ctx, class)
		}
		if err := p.validateClassesModuleConfig(ctx, class, class.ModuleConfig); err != nil {
			return err
		}
		return nil
	default:
		// named vectors configuration
		for targetVector, vectorConfig := range class.VectorConfig {
			if len(targetVector) > schema.TargetVectorNameMaxLength {
				return errors.Errorf("class.VectorConfig target vector name %q is not valid. "+
					"Target vector name should not be longer than %d characters.",
					targetVector, schema.TargetVectorNameMaxLength)
			}
			if !p.targetVectorNameValidator.MatchString(targetVector) {
				return errors.Errorf("class.VectorConfig target vector name %q is not valid, "+
					"in Weaviate target vector names are restricted to valid GraphQL names, "+
					"which must be “/%s/”.", targetVector, schema.TargetVectorNameRegex)
			}
			vectorizer, ok := vectorConfig.Vectorizer.(map[string]interface{})
			if !ok {
				return errors.Errorf("class.VectorConfig.Vectorizer must be an object, got %T", vectorConfig.Vectorizer)
			}
			if len(vectorizer) != 1 {
				return errors.Errorf("class.VectorConfig.Vectorizer must consist only 1 configuration, got: %v", len(vectorizer))
			}
			for modName := range vectorizer {
				if modName == "none" {
					// the class does not use a vectorizer, nothing to do for us
					continue
				}
				if mod := p.GetByName(modName); mod == nil {
					return errors.Errorf("class.VectorConfig.Vectorizer module with name %s doesn't exist", modName)
				}
				if err := p.ValidateModuleConfig(ctx, class, modName, targetVector); err != nil {
					return err
				}
			}
		}
		// a class with named vectors can also keep a legacy vector, vectorized with these class-level settings
		if class.Vectorizer != "" && class.Vectorizer != "none" {
			if err := p.ValidateModuleConfig(ctx, class, class.Vectorizer, ""); err != nil {
				return err
			}
		}
		// check module config configuration in case that there are other none vectorizer modules defined
		if err := p.validateClassesModuleConfigNoneVectorizers(ctx, class, "", class.ModuleConfig); err != nil {
			return err
		}
		return nil
	}
}

// validateEnabledNonVectorizers validates the class-level settings of the enabled generative, reranker and other
// non-vectorizer modules of a class without a vectorizer. Settings of vectorizers and of modules that are not enabled
// are left alone: such a class never reads them.
func (p *Provider) validateEnabledNonVectorizers(ctx context.Context, class *models.Class) error {
	modConfig, ok := class.ModuleConfig.(map[string]interface{})
	if !ok {
		return nil
	}
	for _, modName := range slices.Sorted(maps.Keys(modConfig)) {
		if mod := p.GetByName(modName); mod != nil && !p.isVectorizerModule(mod.Type()) {
			if err := p.ValidateModuleConfig(ctx, class, modName, ""); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *Provider) validateClassesModuleConfigNoneVectorizers(ctx context.Context,
	class *models.Class, targetVector string, moduleConfig interface{},
) error {
	modConfig, ok := moduleConfig.(map[string]interface{})
	if !ok {
		return nil
	}
	for modName := range modConfig {
		mod := p.GetByName(modName)
		if mod == nil {
			return errors.Errorf("module with name %s doesn't exist", modName)
		}
		if !p.isVectorizerModule(mod.Type()) {
			if err := p.ValidateModuleConfig(ctx, class, modName, ""); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *Provider) validateClassesModuleConfig(ctx context.Context,
	class *models.Class, moduleConfig interface{},
) error {
	modConfig, ok := moduleConfig.(map[string]interface{})
	if !ok {
		return nil
	}
	for modName := range modConfig {
		if err := p.ValidateModuleConfig(ctx, class, modName, ""); err != nil {
			return err
		}
	}
	return p.ValidateClassLevelVectorizers(class)
}

// ValidateClassLevelVectorizers rejects a class without named vectors whose class-level moduleConfig configures more
// than one vectorizer, or a vectorizer that needs named vectors.
func (p *Provider) ValidateClassLevelVectorizers(class *models.Class) error {
	modConfig, _ := class.ModuleConfig.(map[string]interface{})
	configuredVectorizers := make([]string, 0, len(modConfig))
	for modName := range modConfig {
		if err := p.ValidateVectorizer(modName); err == nil {
			configuredVectorizers = append(configuredVectorizers, modName)
		}
	}
	slices.Sort(configuredVectorizers)
	if len(configuredVectorizers) > 1 {
		return fmt.Errorf("multiple vectorizers configured in class's moduleConfig: %v. class.vectorizer is set to %q",
			configuredVectorizers, class.Vectorizer)
	}
	if len(configuredVectorizers) == 1 && p.IsMultiVector(configuredVectorizers[0]) {
		return fmt.Errorf("multi vector vectorizer: %q is only allowed to be defined using named vector configuration", configuredVectorizers[0])
	}
	if p.IsMultiVector(class.Vectorizer) {
		return fmt.Errorf("multi vector vectorizer: %q is only allowed to be defined using named vector configuration", class.Vectorizer)
	}
	return nil
}

// ValidateModuleConfig validates the module's settings for targetVector, or its class-level settings if empty, as
// create does. It runs the module's own validation, the blobHash rule for multi-modal vectorizers, and the check of
// the vector's "properties" setting.
func (p *Provider) ValidateModuleConfig(ctx context.Context, class *models.Class, moduleName, targetVector string) error {
	mod := p.GetByName(moduleName)
	cc, ok := mod.(modulecapabilities.ClassConfigurator)
	if !ok {
		return nil
	}
	cfg := NewClassBasedModuleConfig(class, moduleName, "", targetVector, &p.cfg)
	if err := cc.ValidateClass(ctx, class, cfg); err != nil {
		return errors.Wrapf(err, "module '%s'", moduleName)
	}
	if err := p.validateBlobHashNotMixedWithOtherFields(mod, class, cfg, targetVector); err != nil {
		return errors.Wrapf(err, "targetVector '%s'", targetVector)
	}
	if err := p.validateVectorConfig(class, moduleName, targetVector); err != nil {
		return errors.Wrapf(err, "module '%s'", moduleName)
	}
	return nil
}

// validateBlobHashNotMixedWithOtherFields checks that BlobHash properties are
// not configured alongside other vectorizable fields in a multi-modal
// vectorizer. When multiple fields are vectorized together, a partial update to
// a non-blob field triggers re-vectorization which reads the stored blob hash
// (a hex digest) instead of the original media data, producing incorrect
// vectors.
func (p *Provider) validateBlobHashNotMixedWithOtherFields(
	mod modulecapabilities.Module, class *models.Class, cfg *ClassBasedModuleConfig,
	targetVector string,
) error {
	var vectorizer interface {
		VectorizableProperties(cfg *ClassBasedModuleConfig) (bool, []string, error)
	}

	// Try to obtain VectorizableProperties from the module.
	switch v := mod.(type) {
	case modulecapabilities.Vectorizer[[]float32]:
		vectorizer = &vectorizerAdapter[[]float32]{v}
	case modulecapabilities.Vectorizer[[][]float32]:
		vectorizer = &vectorizerAdapter[[][]float32]{v}
	default:
		return nil
	}

	textProps, mediaProps, err := vectorizer.VectorizableProperties(cfg)
	if err != nil || len(mediaProps) == 0 {
		return nil
	}

	// Build a set of property name → data type for quick lookup.
	propTypes := make(map[string][]string, len(class.Properties))
	for _, prop := range class.Properties {
		propTypes[prop.Name] = prop.DataType
	}

	hasBlobHash := false
	for _, name := range mediaProps {
		if dt, ok := propTypes[name]; ok && schema.IsBlobHashDataType(dt) {
			hasBlobHash = true
		}
	}
	if !hasBlobHash {
		return nil
	}

	// Count other vectorizable fields: explicit media props plus, when the
	// module vectorizes all text properties, every text/text[] prop on the class.
	otherFields := len(mediaProps) - 1 // at least 1 is the blob hash
	if textProps {
		for _, prop := range class.Properties {
			if len(prop.DataType) == 1 &&
				(prop.DataType[0] == schema.DataTypeText.String() ||
					prop.DataType[0] == schema.DataTypeTextArray.String()) {
				otherFields++
			}
		}
	}

	if otherFields > 0 {
		return fmt.Errorf("blobHash property cannot be combined with other vectorizable " +
			"fields in a multi-modal vectorizer configuration: after storage the original " +
			"blob data is replaced by its hash and can no longer be used for re-vectorization " +
			"when other fields change. Use a separate named vector for the blobHash property")
	}

	return nil
}

func (p *Provider) validateVectorConfig(class *models.Class, moduleName string, targetVector string) error {
	mod := p.GetByName(moduleName)

	if class.VectorConfig == nil || !p.implementsVectorizer(mod) {
		return nil
	}

	// named vector props need to be a string array
	vectorizer, _ := class.VectorConfig[targetVector].Vectorizer.(map[string]interface{})
	settings, _ := vectorizer[moduleName].(map[string]interface{})
	props, ok := settings["properties"]
	if !ok {
		return nil
	}
	if _, ok := props.([]string); ok {
		return nil
	}
	notNames := fmt.Errorf("properties must be a list of property names, got %v", props)
	list, ok := props.([]interface{})
	if !ok {
		return notNames
	}
	propsTyped := make([]string, len(list))
	for i, v := range list {
		name, ok := v.(string)
		if !ok {
			return notNames
		}
		propsTyped[i] = name
	}
	settings["properties"] = propsTyped
	return nil
}

// vectorizerAdapter adapts the generic Vectorizer interface so we can call
// VectorizableProperties without knowing the concrete embedding type.
type vectorizerAdapter[T dto.Embedding] struct {
	mod modulecapabilities.Vectorizer[T]
}

func (a *vectorizerAdapter[T]) VectorizableProperties(cfg *ClassBasedModuleConfig) (bool, []string, error) {
	return a.mod.VectorizableProperties(cfg)
}
