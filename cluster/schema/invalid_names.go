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

package schema

import (
	"encoding/json"
	"fmt"

	gproto "google.golang.org/protobuf/proto"

	"github.com/weaviate/weaviate/adapters/repos/db/helpers"
	command "github.com/weaviate/weaviate/cluster/proto/api"
	"github.com/weaviate/weaviate/entities/models"
	entSchema "github.com/weaviate/weaviate/entities/schema"
)

// refuseInvalidNames refuses a command that names two classes or adds a null property, which
// panics at the next start. It refuses an invalid name, which would become a directory name or
// leave its vector without an index. The RAFT port takes commands no handler has checked.
func (s *SchemaManager) refuseInvalidNames(req *command.ApplyRequest) error {
	var err error
	switch req.Type {
	case command.ApplyRequest_TYPE_ADD_CLASS, command.ApplyRequest_TYPE_RESTORE_CLASS:
		err = checkNewClassNames(req)
	case command.ApplyRequest_TYPE_UPDATE_CLASS:
		err = s.checkUpdatedClass(req)
	case command.ApplyRequest_TYPE_ADD_PROPERTY:
		sub := command.AddPropertyRequest{}
		if err = json.Unmarshal(req.SubCommand, &sub); err == nil {
			err = s.checkMergedProperties(req.Class, sub.Properties...)
		}
	case command.ApplyRequest_TYPE_UPDATE_PROPERTY:
		sub := command.UpdatePropertyRequest{}
		if err = json.Unmarshal(req.SubCommand, &sub); err == nil {
			err = s.checkMergedProperties(req.Class, sub.Property)
		}
	case command.ApplyRequest_TYPE_ADD_TENANT:
		err = checkTenantNames(req)
	case command.ApplyRequest_TYPE_ADD_REPLICA_TO_SHARD,
		command.ApplyRequest_TYPE_DELETE_REPLICA_FROM_SHARD,
		command.ApplyRequest_TYPE_REPLICATION_REPLICATE_ADD_REPLICA_TO_SHARD,
		command.ApplyRequest_TYPE_UPDATE_SHARD_STATUS:
		sub := struct{ Class string }{}
		if err = json.Unmarshal(req.SubCommand, &sub); err == nil {
			err = checkSameClass(req.Class, sub.Class)
		}
	default:
		return nil
	}
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	return nil
}

func checkNewClassNames(req *command.ApplyRequest) error {
	sub := command.AddClassRequest{}
	if err := json.Unmarshal(req.SubCommand, &sub); err != nil {
		return err
	}
	if sub.Class == nil {
		return fmt.Errorf("nil class")
	}
	if err := checkSameClass(req.Class, sub.Class.Class); err != nil {
		return err
	}
	if _, err := entSchema.ValidateQualifiedClassName(req.Class); err != nil {
		return err
	}
	if sub.State != nil {
		if err := sub.State.ValidateShardNames(); err != nil {
			return err
		}
	}
	if err := checkNoNilProperty(sub.Class.Properties); err != nil {
		return err
	}
	// A backup can hold a name that was reserved after its class was created.
	checkName := checkNewPropertyName
	if req.Type == command.ApplyRequest_TYPE_RESTORE_CLASS {
		checkName = checkPropertyName
	}
	for _, prop := range sub.Class.Properties {
		if err := checkName(prop.Name); err != nil {
			return err
		}
	}
	return checkNewVectorNames(sub.Class.VectorConfig, nil)
}

// checkUpdatedClass skips property names, because the update repeats the stored ones and
// the apply refuses to change them. It checks the vectors of an update with FieldsToUpdate
// too, because nodes on older versions ignore that field and store every vector.
func (s *SchemaManager) checkUpdatedClass(req *command.ApplyRequest) error {
	sub := command.UpdateClassRequest{}
	if err := json.Unmarshal(req.SubCommand, &sub); err != nil {
		return err
	}
	if sub.Class == nil {
		return fmt.Errorf("nil class")
	}
	if err := checkSameClass(req.Class, sub.Class.Class); err != nil {
		return err
	}
	if sub.State != nil {
		if err := sub.State.ValidateShardNames(); err != nil {
			return err
		}
	}
	if err := checkNoNilProperty(sub.Class.Properties); err != nil {
		return err
	}
	var stored map[string]models.VectorConfig
	if class, _ := s.schema.ReadOnlyClass(req.Class); class != nil {
		stored = class.VectorConfig
	}
	return checkNewVectorNames(sub.Class.VectorConfig, stored)
}

// checkNewVectorNames checks the names that stored lacks, because an update repeats the
// stored ones. It accepts names that are safe on disk but that the REST handlers refuse,
// such as "my-vec", because a node on an older version still sends them.
func checkNewVectorNames(vectors, stored map[string]models.VectorConfig) error {
	for name, cfg := range vectors {
		if _, ok := stored[name]; ok {
			continue
		}
		if !helpers.TargetVectorIndexable(name, cfg.VectorIndexType) {
			return fmt.Errorf("target vector name %q cannot be used in file names of vector index type %q",
				entSchema.TargetVectorNameForLog(name), cfg.VectorIndexType)
		}
	}
	return nil
}

// checkSameClass refuses a command whose subcommand names another class. The leader checks
// the command's class, but the apply can change the subcommand's. A replica command's apply
// changes the schema of the first and the shards of the second.
func checkSameClass(commandClass, subCommandClass string) error {
	if subCommandClass != commandClass {
		return fmt.Errorf("command names class %q but carries class %q", commandClass, subCommandClass)
	}
	return nil
}

// checkMergedProperties checks the names the class does not hold, which the apply adds.
// A held name can predate today's rules, and auto-schema and index changes still send it.
func (s *SchemaManager) checkMergedProperties(className string, props ...*models.Property) error {
	if err := checkNoNilProperty(props); err != nil {
		return err
	}
	class, _ := s.schema.ReadOnlyClass(className)
	for _, prop := range props {
		if class != nil && findProp(class, prop.Name) != nil {
			continue
		}
		if err := checkNewPropertyName(prop.Name); err != nil {
			return err
		}
	}
	return nil
}

func checkPropertyName(name string) error {
	_, err := entSchema.ValidatePropertyName(name)
	return err
}

func checkNewPropertyName(name string) error {
	if err := checkPropertyName(name); err != nil {
		return err
	}
	if err := entSchema.ValidateReservedPropertyNameIgnoringCase(name); err != nil {
		return err
	}
	return entSchema.ValidateReservedPropertyNameSuffix(name)
}

func checkNoNilProperty(props []*models.Property) error {
	for _, prop := range props {
		if prop == nil {
			return fmt.Errorf("nil property")
		}
		if err := checkNoNilNestedProperty(prop.NestedProperties); err != nil {
			return err
		}
	}
	return nil
}

func checkNoNilNestedProperty(props []*models.NestedProperty) error {
	for _, prop := range props {
		if prop == nil {
			return fmt.Errorf("nil nested property")
		}
		if err := checkNoNilNestedProperty(prop.NestedProperties); err != nil {
			return err
		}
	}
	return nil
}

func checkTenantNames(req *command.ApplyRequest) error {
	sub := &command.AddTenantsRequest{}
	if err := gproto.Unmarshal(req.SubCommand, sub); err != nil {
		return err
	}
	for _, tenant := range sub.Tenants {
		if err := entSchema.ValidateTenantName(tenant.GetName()); err != nil {
			return err
		}
	}
	return nil
}
