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

package postingedge

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

// What the index tells of its healing by blocks to whoever watches it from
// outside: three series a shard, in the families and with the labels HFresh
// sets its own in (hfresh/metrics.go), so that whoever benchmarks the two
// reads them the same way, and a log line at each moment the healing settles.
//
//   - vector_index_pending_background_operations{operation="heal"} is what is
//     left that can still change an edge of the index (healPending): the
//     recent vectors, those a merge made recent again among them; the
//     completions that wait and those in flight; the postings the blocks in
//     flight hold; the records of queries in line (only with the demand
//     variant); the vectors kept aside that the index takes in, while its base
//     is due or being built, or once it has one; and one while a pass over the
//     deleted vectors is on or due, which changes edges and may make members
//     recent again. It is 0 exactly when nothing is left that can change an
//     edge until the index is given something more, and it stays 0 at rest.
//     The changes to the edges that wait in memory for the rows of their
//     postings (growIndex.pending, under its budget) are not in it: they change
//     no edge, they are the lists every read of the index already takes, and
//     nothing writes them at rest (a write of their posting that is due, the
//     budget, or the close does), so a count of them would not fall to 0. Nor
//     are the vectors the brake let in that have not arrived: they are inserts
//     of callers that have not returned, and count once they arrive.
//   - vector_index_operations{operation="create"} is the vectors inserted, as
//     HFresh counts its own: those the callers added that went in, those kept
//     aside while there is no base among them, and not the replays left out.
//     It only grows.
//   - vector_index_background_operations_count{operation="heal"} is the
//     recent vectors that became old: almost all of them settled, and the rest
//     were deleted, or taken out, while recent. It only grows.
//
// The last two are set only where the index heals by blocks. The two counts
// are of this process: they start from 0 when the index opens, as HFresh's.
// A shard that is dropped has its series deleted with every other series of
// its own (monitoring.PrometheusMetrics.DeleteShard); an index that closes
// takes back what it added to the pending gauge, for the series the shards of
// a node share when the metrics are grouped.
//
// The settling is logged, at most once a second a shard for each, when the
// recent vectors fall to 0, which is what the harness of the experiments
// calls settled (healStats().RecentVectors == 0), and when the pending gauge
// falls to 0. The second comes later by design: a posting that settles queues
// the completion of its badly covered vectors, which runs after its last
// recent vector became old, and the block that settled it lets its postings
// go after that too.

const (
	// healWatchEvery is how often the watch looks at the healing without
	// being poked, and healWatchMin the shortest time between two looks: the
	// pokes come with every vector that settles.
	healWatchEvery = time.Second
	healWatchMin   = 5 * time.Millisecond
	// healSettledLogEvery is how often a shard logs that its healing settled,
	// of each kind, at most.
	healSettledLogEvery = time.Second
)

// healWatch publishes what the index counts and tells of the moments its
// healing settles. Its methods do nothing on a nil watch.
type healWatch struct {
	logger           logrus.FieldLogger
	class, shard, id string
	// heals tells that the index heals by blocks: only then is there anything
	// to look at, a pending gauge and a count of the vectors that settled.
	heals bool

	// The series, nil without metrics.
	pendingGauge  prometheus.Gauge
	insertsGauge  prometheus.Gauge
	settledGauge  prometheus.Gauge
	insertedCount atomic.Int64
	settledCount  atomic.Int64

	// kick wakes whoever looks at the healing in the background.
	kick chan struct{}

	mu sync.Mutex
	// published is what this index added to the pending gauge.
	published int64
	// recent and pending follow the recent vectors and what is left that can
	// still change an edge, look after look.
	recent, pending healSettleLog
}

// newHealWatch returns the watch of an index with the given config, which
// was validated.
func newHealWatch(cfg *PersistentConfig) *healWatch {
	w := &healWatch{
		logger: cfg.Logger, class: cfg.ClassName, shard: cfg.ShardName, id: cfg.ID,
		heals: cfg.blockHeal != nil,
		kick:  make(chan struct{}, 1),
	}
	prom := cfg.PrometheusMetrics
	if prom == nil {
		return w
	}
	class, shard := cfg.ClassName, cfg.ShardName
	if prom.Group {
		class, shard = "n/a", "n/a"
	}
	op := func(name string) prometheus.Labels {
		return prometheus.Labels{"operation": name, "class_name": class, "shard_name": shard}
	}
	w.insertsGauge = prom.VectorIndexOperations.With(op("create"))
	if w.heals {
		w.pendingGauge = prom.VectorIndexPendingBackgroundOperations.With(op("heal"))
		w.settledGauge = prom.VectorIndexBackgroundOperationsCount.With(op("heal"))
	}
	return w
}

// inserted counts n vectors that went in.
func (w *healWatch) inserted(n int) {
	if w == nil || n <= 0 {
		return
	}
	w.insertedCount.Add(int64(n))
	if w.insertsGauge != nil {
		w.insertsGauge.Add(float64(n))
	}
}

// settledOne counts a recent vector that became old.
func (w *healWatch) settledOne() {
	if w == nil {
		return
	}
	w.settledCount.Add(1)
	if w.settledGauge != nil {
		w.settledGauge.Inc()
	}
	w.poke()
}

// poke tells whoever looks at the healing that what waits may have ended. It
// never waits.
func (w *healWatch) poke() {
	if w == nil {
		return
	}
	select {
	case w.kick <- struct{}{}:
	default:
	}
}

// healPending is what is left that can still change an edge of the index,
// by part.
type healPending struct {
	recent              int
	completionsWaiting  int
	completionsInFlight int
	busyPostings        int
	records             int
	aside               int
	cleanup             int
	// The most the members and the distances the healing keeps in memory
	// took since the index opened (grow_heal_kept.go, grow_heal_dists.go),
	// and the distances of the lists the blocks read from their bucket and
	// took from memory: logged when nothing is left, not pending.
	keptPeak, distsPeak  int64
	distsRead, distsKept int64
	// letGoes counts the times the backlog emptied and what the healing
	// kept for it was let go (growHeal.countLetGo).
	letGoes int64
}

func (h healPending) total() int64 {
	return int64(h.recent + h.completionsWaiting + h.completionsInFlight + h.busyPostings + h.records +
		h.aside + h.cleanup)
}

// healPending reads what is left that can still change an edge of the index.
// A closed or stopped index has nothing left: nothing changes it any more.
// The caller holds none of the locks of the index.
func (p *Persistent) healPending() healPending {
	var pend healPending
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed || p.failed != nil {
		return pend
	}
	if p.building || p.baseDue() || (p.g != nil && len(p.staged) > 0) {
		// The vectors kept aside go in once the base is built, or now.
		pend.aside = len(p.staged)
	}
	g := p.g
	if g == nil {
		return pend
	}
	if g.brokenErr() != nil {
		return healPending{}
	}
	if p.cleanActive.Load() || g.cleanDueNow() {
		pend.cleanup = 1
	}
	if h := g.heal; h != nil {
		h.pending(&pend)
	}
	return pend
}

// pending reads what waits for the healing: the recent vectors, the
// completions that wait and those in flight, the postings the blocks in
// flight hold, and the records of queries in line. A vector that arrives
// between the two reads, with an insert that writes next to the searches
// (Persistent.writeShared), is not counted: it is read as if it came after
// both. One that a block took in between is in flight at the second, and
// counted there. The caller holds what a search holds.
func (h *growHeal) pending(pend *healPending) {
	h.mu.RLock()
	pend.recent = len(h.recents)
	h.mu.RUnlock()
	h.pickMu.Lock()
	pend.completionsWaiting, pend.completionsInFlight = len(h.completions), len(h.completing)
	pend.busyPostings = len(h.busy)
	h.pickMu.Unlock()
	pend.records = len(h.records)
	_, pend.keptPeak, _ = h.keptHeap()
	_, pend.distsPeak = h.distsHeap()
	h.statsMu.Lock()
	pend.distsRead, pend.distsKept = h.stats.DistsRead.N, h.stats.DistsKept.N
	h.statsMu.Unlock()
	pend.letGoes = h.letGoes.Load()
}

// observeHeal looks at the healing once: it publishes what is left that can
// still change an edge, and logs the moments it settles.
func (p *Persistent) observeHeal() {
	if p.watch == nil || !p.watch.heals {
		return
	}
	pend := p.healPending()
	p.watch.observe(p.cfg.now(), pend)
}

// startWatch starts the goroutine that looks at the healing, which ends when
// ctx does, and returns what waits for it to have ended. It looks every
// healWatchEvery, and when it is poked, healWatchMin apart at least.
func (p *Persistent) startWatch(ctx context.Context) (wait func()) {
	done := make(chan struct{})
	enterrors.GoWrapper(func() {
		defer close(done)
		tick := time.NewTicker(healWatchEvery)
		defer tick.Stop()
		var last time.Time
		for {
			select {
			case <-ctx.Done():
				return
			case <-p.watch.kick:
				if wait := healWatchMin - time.Since(last); wait > 0 {
					timer := time.NewTimer(wait)
					select {
					case <-ctx.Done():
						timer.Stop()
						return
					case <-timer.C:
					}
				}
			case <-tick.C:
			}
			last = time.Now()
			p.observeHeal()
		}
	}, p.logger)
	return func() { <-done }
}

// observe publishes what is left that can still change an edge, as of the
// given time, and logs the moments the recent vectors, and then all of it,
// fall to 0.
func (w *healWatch) observe(at time.Time, pend healPending) {
	if w == nil || !w.heals {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	total := pend.total()
	if w.pendingGauge != nil && total != w.published {
		w.pendingGauge.Add(float64(total - w.published))
		w.published = total
	}
	if log, fell := w.recent.see(at, int64(pend.recent)); log {
		w.logger.WithFields(logrus.Fields{
			"action":   "postingedge_heal_settled",
			"class":    w.class,
			"shard":    w.shard,
			"id":       w.id,
			"at":       fell.Format(time.RFC3339Nano),
			"inserted": w.insertedCount.Load(),
			"settled":  w.settledCount.Load(),
			"pending":  total,
		}).Info("posting-edge healing: no recent vector is left, every vector the index took in has settled")
	}
	if log, fell := w.pending.see(at, total); log {
		fields := logrus.Fields{
			"action":   "postingedge_heal_done",
			"class":    w.class,
			"shard":    w.shard,
			"id":       w.id,
			"at":       fell.Format(time.RFC3339Nano),
			"inserted": w.insertedCount.Load(),
			"settled":  w.settledCount.Load(),
			// The most the healing kept in memory of the postings and of
			// the distances of the edges, which it lets go once nothing is
			// left.
			"kept_peak_bytes":  pend.keptPeak,
			"dists_peak_bytes": pend.distsPeak,
			// The distances of the lists the blocks read from their bucket,
			// and those they took from memory, since the index opened.
			"dists_read": pend.distsRead,
			"dists_kept": pend.distsKept,
			// The times the backlog emptied and what the healing kept for it
			// was let go, since the index opened.
			"let_goes": pend.letGoes,
		}
		if recentAt := w.recent.fellAt; w.recent.was == 0 && !recentAt.IsZero() && !fell.Before(recentAt) {
			// How long after the recent vectors fell to 0.
			fields["after_recent_settled"] = fell.Sub(recentAt).String()
		}
		w.logger.WithFields(fields).Info("posting-edge healing: nothing is left that can change an edge, " +
			"vector_index_pending_background_operations{operation=\"heal\"} is 0")
	}
}

// close takes back what the index added to the pending gauge: once it is
// closed nothing of it is pending.
func (w *healWatch) close() {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.pendingGauge != nil && w.published != 0 {
		w.pendingGauge.Add(float64(-w.published))
	}
	w.published = 0
}

// healSettleLog follows a count look after look, for a line at every fall to
// 0: at most one every healSettledLogEvery, and a fall that comes sooner is
// logged once that much has passed, if the count is still 0 then. A count
// that stays at 0 logs nothing.
type healSettleLog struct {
	// was is the count of the last look; fellAt when it last fell to 0.
	was    int64
	fellAt time.Time
	// owed tells of a fall not logged yet, and loggedAt is when the last line
	// was.
	owed     bool
	loggedAt time.Time
}

// see takes the count of a look at the given time, and tells whether to log
// a fall to 0 now, and when that fall was.
func (l *healSettleLog) see(at time.Time, count int64) (bool, time.Time) {
	fell := l.was > 0 && count == 0
	l.was = count
	switch {
	case count > 0:
		// It rose again: a fall not logged yet is not the last one.
		l.owed = false
		return false, time.Time{}
	case fell:
		l.fellAt, l.owed = at, true
	}
	if !l.owed || (!l.loggedAt.IsZero() && at.Sub(l.loggedAt) < healSettledLogEvery) {
		return false, time.Time{}
	}
	l.owed, l.loggedAt = false, at
	return true, l.fellAt
}

// logHealOn says, once the index is open, that it heals by blocks, and how.
func (p *Persistent) logHealOn() {
	c := p.cfg.blockHeal
	if c == nil {
		return
	}
	form := "votes"
	if c.form == healFormCentroids {
		form = "centroids"
	}
	completion := "off"
	if c.completes() {
		completion = fmt.Sprintf("%d/%d", c.completeNearest, c.completeMissing)
		if c.completesByBatch() {
			completion = fmt.Sprintf("batch%d", c.completeReach)
		}
	}
	p.logger.WithFields(logrus.Fields{
		"action":          "postingedge_block_heal",
		"class":           p.cfg.ClassName,
		"shard":           p.cfg.ShardName,
		"id":              p.cfg.ID,
		"form":            form,
		"block_postings":  c.blockPostings,
		"threshold":       c.threshold,
		"completion":      completion,
		"deposit":         c.deposit,
		"keep_estimators": c.keeps(),
		"workers":         c.workers,
		"brake_every":     c.brakeEvery,
		"refresh_edges":   p.cfg.refreshEdges,
	}).Info("the posting-edge index heals its edges by blocks in the background")
}
