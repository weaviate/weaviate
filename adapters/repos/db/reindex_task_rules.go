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

package db

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/weaviate/weaviate/cluster/distributedtask"
	"github.com/weaviate/weaviate/entities/models"
	entschema "github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/sharding"
)

type ReindexTaskRules struct{}

var _ distributedtask.TaskRules = ReindexTaskRules{}

func (ReindexTaskRules) Admit(task *distributedtask.Task, existing []*distributedtask.Task,
	live map[string]map[string]uint64, class *models.Class,
) (*distributedtask.Task, error) {
	h, ok := ReindexHeaderOf(task)
	if !ok || !h.ViewServed {
		return nil, nil
	}
	for i := 0; class != nil && i < len(h.Properties); i++ {
		prop, err := entschema.GetPropertyByName(class, h.Properties[i])
		if err != nil || !reindexTypeFitsProperty(h, prop) {
			return nil, distributedtask.NewTaskPropertyChangedError(h.Collection(), h.Properties[i])
		}
	}
	a := reindexAdmission(h, existing)
	if a.conflict != nil {
		return nil, distributedtask.NewTaskPartlyMigratedError(h.Collection())
	}
	highest := a.highest
	for _, prop := range h.Properties {
		for _, gen := range live[prop] {
			highest = max(highest, gen)
		}
	}
	h.Generation = highest + 1
	if a.kept != nil {
		h.Generation = a.keptGen
		task.TakeOver(a.kept)
	}
	payload, err := json.Marshal(h.ReindexTaskPayload)
	if err != nil {
		return nil, fmt.Errorf("encode reindex payload: %w", err)
	}
	task.SetHeader(payload, h)
	return a.kept, nil
}

type admission struct {
	highest, keptGen uint64
	kept, conflict   *distributedtask.Task
}

// A run may take over a partial run only if it covers that run's whole scope: the taken-over
// run is deleted, so a tenant it failed on but the new run never rebuilds would be reported nowhere.
func reindexAdmission(h ReindexTaskHeader, existing []*distributedtask.Task) admission {
	var a admission
	var scope map[string]struct{}
	covers := func(tenants []string) bool {
		if len(h.Tenants) == 0 {
			return true
		}
		if len(tenants) == 0 {
			return false
		}
		if scope == nil {
			scope = make(map[string]struct{}, len(h.Tenants))
			for _, t := range h.Tenants {
				scope[t] = struct{}{}
			}
		}
		for _, t := range tenants {
			if _, ok := scope[t]; !ok {
				return false
			}
		}
		return true
	}
	for _, other := range existing {
		oh, ok := ReindexHeaderOf(other)
		if !ok || oh.Generation == 0 || !sameReindexProperties(oh, h) {
			continue
		}
		a.highest = max(a.highest, oh.Generation)
		switch {
		case !ReindexLeftPartial(other):
		case !sameReindexTarget(oh.ReindexTaskPayload, h.ReindexTaskPayload) || !covers(oh.Tenants):
			if a.conflict == nil || other.Version > a.conflict.Version {
				a.conflict = other
			}
		case oh.Generation > a.keptGen:
			a.kept, a.keptGen = other, oh.Generation
		}
	}
	return a
}

func ReindexAdmissionConflict(payload ReindexTaskPayload, existing []*distributedtask.Task, tenantCounts bool) string {
	conflict := reindexAdmission(ReindexTaskHeader{ReindexTaskPayload: payload}, existing).conflict
	if conflict == nil {
		return ""
	}
	h, _ := ReindexHeaderOf(conflict)
	return fmt.Sprintf("%s; finish the migration with %s",
		ReindexMigratedPhrase(conflict.SwapDecidedGroups, conflict.GroupTotal(), payload.Properties[0], tenantCounts),
		ReindexResubmitCommand(&h.ReindexTaskPayload, payload.Properties[0]))
}

// A finished full run's flip already made the class serve it, so it deletes the runs it covers.
func (ReindexTaskRules) Ended(task *distributedtask.Task, existing []*distributedtask.Task) distributedtask.EndRuling {
	h, ok := ReindexHeaderOf(task)
	if !ok || h.Generation == 0 {
		return distributedtask.EndRuling{}
	}
	flipped := task.Status == distributedtask.TaskStatusFinished && len(h.Tenants) == 0
	ruling := distributedtask.EndRuling{Compact: !flipped}
	if flipped {
		ruling.Remove = append(ruling.Remove, task)
	}
	types, _ := ReindexIndexTypes(h.MigrationType)
	for _, other := range existing {
		oh, ok := ReindexHeaderOf(other)
		if !ok || other == task || !other.Status.IsTerminal() || !sameReindexProperties(oh, h) ||
			!coversIndexTypes(types, oh.MigrationType) {
			continue
		}
		if flipped {
			ruling.Remove = append(ruling.Remove, other)
			continue
		}
		if oh.Generation == 0 || oh.Generation >= h.Generation {
			continue
		}
		lost := switchedInBoth(task, other)
		switch {
		case len(lost) == 0:
		case len(lost) == len(other.SwapDecidedGroups):
			ruling.Remove = append(ruling.Remove, other)
		default:
			if ruling.Forget == nil {
				ruling.Forget = map[*distributedtask.Task][]string{}
			}
			ruling.Forget[other] = lost
		}
	}
	return ruling
}

func (ReindexTaskRules) IndexOff(collection, property, indexType string, existing []*distributedtask.Task,
	classLive map[string]map[string]uint64,
) (uint64, distributedtask.EndRuling) {
	var live uint64
	var covered distributedtask.EndRuling
	for _, task := range existing {
		h, ok := ReindexRunServingIndex(task, collection, property, indexType)
		if !ok {
			continue
		}
		live = max(live, h.Generation)
		types, _ := ReindexIndexTypes(h.MigrationType)
		liveCovers := func(t string) bool { return t == indexType || classLive[property][t] >= h.Generation }
		if task.Status.IsTerminal() && len(h.Properties) == 1 && !slices.ContainsFunc(types, func(t string) bool { return !liveCovers(t) }) {
			covered.Remove = append(covered.Remove, task)
		}
	}
	return live, covered
}

func ReindexRunServingIndex(task *distributedtask.Task, collection, property, indexType string) (ReindexTaskHeader, bool) {
	h, ok := ReindexHeaderOf(task)
	if !ok || h.Generation == 0 || len(task.SwapDecidedGroups) == 0 ||
		!strings.EqualFold(h.Collection(), collection) || !slices.Contains(h.Properties, property) {
		return ReindexTaskHeader{}, false
	}
	types, _ := ReindexIndexTypes(h.MigrationType)
	return h, slices.Contains(types, indexType)
}

func (ReindexTaskRules) BornSwitched(task *distributedtask.Task) bool {
	h, ok := ReindexHeaderOf(task)
	return ok && h.Generation > 0 && len(h.Tenants) == 0
}

func MigrationUnitID(shardName, nodeName string) string {
	return shardName + "__" + nodeName
}

func (ReindexTaskRules) Units(header distributedtask.TaskHeader, state *sharding.State, switched map[string]time.Time,
) ([]distributedtask.UnitSpec, error) {
	h, ok := header.(ReindexTaskHeader)
	if !ok {
		return nil, fmt.Errorf("not a reindex task header: %T", header)
	}
	shards := slices.Compact(slices.Sorted(slices.Values(h.Tenants)))
	if len(shards) == 0 {
		shards = slices.Sorted(maps.Keys(state.Physical))
	}
	specs := make([]distributedtask.UnitSpec, 0, 3*len(shards))
	missing, notHot := false, 0
	for _, name := range shards {
		group := ""
		if state.PartitioningEnabled {
			group = name
		}
		physical, ok := state.Physical[name]
		_, isSwitched := switched[group]
		// A switched tenant needs no build, but a hot one still gets units so the run's last step waits for its replicas.
		switch {
		case !ok:
			missing = true
			continue
		case isHotTenant(physical.Status):
		case isSwitched:
			continue
		default:
			notHot++
			continue
		}
		for _, node := range physical.BelongsToNodes {
			if node != "" {
				specs = append(specs, distributedtask.UnitSpec{
					ID: MigrationUnitID(name, node), GroupID: group, Shard: name, Node: node,
				})
			}
		}
	}
	if missing {
		return nil, distributedtask.NewTenantsMissingError(h.Collection())
	}
	if notHot > 0 {
		return nil, distributedtask.NewTenantsNotHotError(h.Collection(), notHot)
	}
	return specs, nil
}

// isHotTenant also accepts an unset status, which a shard of a single-tenant collection has.
func isHotTenant(status string) bool {
	switch entschema.ActivityStatus(status) {
	case models.TenantActivityStatusHOT, models.TenantActivityStatusACTIVE:
		return true
	default:
		return false
	}
}

func coversIndexTypes(types []string, older ReindexMigrationType) bool {
	olderTypes, known := ReindexIndexTypes(older)
	return known && containsAll(types, olderTypes)
}

func containsAll(have, want []string) bool {
	return !slices.ContainsFunc(want, func(s string) bool { return !slices.Contains(have, s) })
}

func switchedInBoth(a, b *distributedtask.Task) []string {
	var both []string
	for group := range a.SwapDecidedGroups {
		if _, ok := b.SwapDecidedGroups[group]; ok {
			both = append(both, group)
		}
	}
	return both
}

// sameReindexProperties refuses overlaps, or the other properties' switched tenants lose their task.
func sameReindexProperties(a, b ReindexTaskHeader) bool {
	if !strings.EqualFold(a.Collection(), b.Collection()) || len(a.Properties) != len(b.Properties) {
		return false
	}
	return containsAll(b.Properties, a.Properties)
}

func sameReindexTarget(a, b ReindexTaskPayload) bool {
	return a.MigrationType == b.MigrationType && a.TargetTokenization == b.TargetTokenization &&
		a.BucketStrategy == b.BucketStrategy
}
