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

package replica

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/cluster/router/types"
	"github.com/weaviate/weaviate/cluster/utils"
	"github.com/weaviate/weaviate/entities/backgroundaccess"
	enterrors "github.com/weaviate/weaviate/entities/errors"
	"github.com/weaviate/weaviate/entities/lsmkv"
	replicaerrors "github.com/weaviate/weaviate/usecases/replica/errors"
	"github.com/weaviate/weaviate/usecases/usagelimits"
)

const (
	defaultBackOffInitialInterval = time.Millisecond * 250
	defaultBackOffMaxElapsedTime  = time.Second * 128
)

type (
	// readyOp asks a replica if it is ready to commit
	readyOp func(_ context.Context, host, requestID string) error

	// readyOp asks a replica to execute the actual operation
	commitOp[T any] func(_ context.Context, host, requestID string) (T, error)

	// readOp defines a generic read operation
	readOp[T any] func(_ context.Context, host string, fullRead bool) (T, error)

	// onResult defines a hook called when the coordinator reads a result from the commitCh
	onResult[T any] func(result Result[T], successes []T, failures []T) ([]T, []T, bool, error)

	// onFlatten defines a hook to flatten results into a single of outputs
	onFlatten[T, R any] func(batchSize int, results []T, defaultErr error) []R

	// coordinator coordinates replication of write and read requests
	coordinator[T, R any] struct {
		Client
		Router  types.Router
		metrics *Metrics
		log     logrus.FieldLogger
		Class   string
		Shard   string
		TxID    string // transaction ID
		// wait twice this duration for the first Pull backoff for each host
		pullBackOffPreInitialInterval time.Duration
		pullBackOffMaxElapsedTime     time.Duration // stop retrying after this long
		deletionStrategy              string
		// skipReachabilityCheck is passed to Pull's read plan. Only Finder.CountObjects sets it.
		skipReachabilityCheck bool
	}
)

// NewWriteCoordinator used by the replicator to write objects to replicas
func NewWriteCoordinator[T, R any](client Client,
	router types.Router,
	metrics *Metrics,
	className, shard, requestID string,
	l logrus.FieldLogger,
) *coordinator[T, R] {
	return &coordinator[T, R]{
		Client:                        client,
		Router:                        router,
		metrics:                       metrics,
		log:                           l,
		Class:                         className,
		Shard:                         shard,
		TxID:                          requestID,
		pullBackOffPreInitialInterval: defaultBackOffInitialInterval / 2,
		pullBackOffMaxElapsedTime:     defaultBackOffMaxElapsedTime,
	}
}

// NewReadCoordinator used by the Finder to read objects from replicas
func NewReadCoordinator[T any](router types.Router,
	metrics *Metrics,
	className, shard, deletionStrategy string,
	log logrus.FieldLogger,
) *coordinator[T, any] {
	return &coordinator[T, any]{
		Router:                        router,
		Class:                         className,
		Shard:                         shard,
		log:                           log,
		metrics:                       metrics,
		pullBackOffPreInitialInterval: defaultBackOffInitialInterval / 2,
		pullBackOffMaxElapsedTime:     defaultBackOffMaxElapsedTime,
		deletionStrategy:              deletionStrategy,
	}
}

var _ Client = (*coordinator[any, any])(nil)

// broadcast sends write request to all replicas (first phase of a two-phase commit)
func (c *coordinator[T, R]) broadcast(ctx context.Context,
	replicas []string,
	op readyOp, level int,
) <-chan Result[string] {
	// prepare tells replicas to be ready
	prepare := func() <-chan Result[string] {
		resChan := make(chan Result[string], len(replicas))
		f := func() { // broadcast
			defer close(resChan)
			var wg sync.WaitGroup
			wg.Add(len(replicas))
			for _, replica := range replicas {
				replica := replica
				g := func() {
					defer wg.Done()
					err := op(ctx, replica, c.TxID)
					resChan <- Result[string]{replica, err}
				}
				enterrors.GoWrapper(g, c.log)
			}
			wg.Wait()
		}
		enterrors.GoWrapper(f, c.log)
		return resChan
	}

	// handle responses to prepare requests
	resChan := make(chan Result[string], len(replicas))
	required := level
	f := func() {
		defer close(resChan)
		actives := make([]Result[string], 0, level) // cache for active replicas
		var replicaErrs []error
		var refusals []Result[string]
		for r := range prepare() {
			if r.Err != nil { // connection error
				if isLimitRefusal(r.Err) {
					refusals = append(refusals, r)
				} else {
					c.log.WithField("op", "broadcast").Warn(r.Err)
				}
				// Attach the failing replica identifier so the resulting
				// error remains actionable regardless of whether the
				// per-replica op wrapped it with host context.
				replicaErrs = append(replicaErrs, annotateReplicaErr(r.Value, r.Err))
				continue
			}

			level--
			if level > 0 { // cache since level has not been reached yet
				actives = append(actives, r)
				continue
			}
			if level == 0 { // consistency level has been reached
				for _, x := range actives {
					resChan <- x
				}
			}
			resChan <- r
		}
		c.logLimitRefusals(refusals, level <= 0)
		if level > 0 { // abort: nothing has been sent to the caller
			abort := &prepareAbortError{
				err:       replicaerrors.NewNotEnoughReplicasErrorWithCounts(required, len(actives), errors.Join(replicaErrs...)),
				limitOnly: len(refusals) > 0 && len(refusals) == len(replicaErrs),
			}
			if len(refusals) > len(replicas)-required {
				abort.limit = limitFromRefusal(refusals[0].Err)
			}
			fs := logrus.Fields{"op": "broadcast", "active": len(actives), "total": len(replicas), "limit_refused": len(refusals)}
			if abort.limitOnly {
				c.log.WithFields(fs).Debug("abort")
			} else {
				c.log.WithFields(fs).Error("abort")
			}
			for _, node := range replicas {
				c.Abort(ctx, node, c.Class, c.Shard, c.TxID)
			}
			resChan <- Result[string]{Err: abort}
		}
	}
	enterrors.GoWrapper(f, c.log)
	return resChan
}

// commitAll tells replicas to commit pending updates related to a specific request
// (second phase of a two-phase commit)
func (c *coordinator[T, R]) commitAll(ctx context.Context,
	broadcastCh <-chan Result[string],
	op commitOp[T],
	callback func(successful int, abortErr error),
) <-chan Result[T] {
	replyCh := make(chan Result[T], cap(broadcastCh))
	f := func() { // tells active replicas to commit
		// tells active replicas to commit

		var successful atomic.Int32
		var abortErr error

		defer func() {
			if callback != nil {
				callback(int(successful.Load()), abortErr)
			}
		}()

		wg := sync.WaitGroup{}

		for res := range broadcastCh {
			if res.Err != nil {
				abortErr = res.Err
				replyCh <- Result[T]{Err: res.Err}
				continue
			}
			replica := res.Value
			wg.Add(1)
			g := func() {
				defer wg.Done()
				resp, err := op(ctx, replica, c.TxID)
				if err == nil {
					successful.Add(1)
				}
				replyCh <- Result[T]{resp, err}
			}
			enterrors.GoWrapper(g, c.log)
		}

		wg.Wait()
		close(replyCh)
	}
	enterrors.GoWrapper(f, c.log)

	return replyCh
}

func (c *coordinator[T, R]) read(
	level int,
	ch <-chan Result[T],
	onResult onResult[T],
	onFlatten onFlatten[T, R],
	batchSize int,
) []R {
	required := level
	failures := make([]T, 0, level)
	successes := make([]T, 0, level)
	var replicaErrs []error
	for x := range ch {
		var err error
		var shouldDecreaseLevel bool
		successes, failures, shouldDecreaseLevel, err = onResult(x, successes, failures)
		if err != nil {
			replicaErrs = append(replicaErrs, err)
		}
		if shouldDecreaseLevel {
			level--
		}
		if level == 0 { // consistency level reached
			return onFlatten(batchSize, successes, nil)
		}
	}
	var finalErr error
	if level > 0 {
		joined := errors.Join(replicaErrs...)
		// If the upstream failure is already a "not enough replicas" error
		// (e.g. broadcast aborted and sent its own NotEnoughReplicasError),
		// surface it directly instead of nesting another wrapper.
		if errors.Is(joined, replicaerrors.ErrReplicas) {
			finalErr = joined
		} else {
			finalErr = replicaerrors.NewNotEnoughReplicasErrorWithCounts(required, required-level, joined)
		}
	}
	failures = append(failures, successes...)
	return onFlatten(batchSize, failures, finalErr)
}

// Push pushes updates to all replicas of a specific shard
func (c *coordinator[T, R]) Push(ctx context.Context,
	cl types.ConsistencyLevel,
	ask readyOp,
	com commitOp[T],
	onResult onResult[T],
	onFlatten onFlatten[T, R],
	batchSize int,
) ([]R, error) {
	options := c.Router.BuildRoutingPlanOptions(c.Shard, c.Shard, cl, "")
	writeRoutingPlan, err := c.Router.BuildWriteRoutingPlan(options)
	if err != nil {
		return nil, fmt.Errorf("%w : class %q shard %q", err, c.Class, c.Shard)
	}

	level := writeRoutingPlan.IntConsistencyLevel

	//nolint:govet // we expressely don't want to cancel that context as the timeout will take care of it
	ctxWithTimeout, _ := context.WithTimeout(backgroundaccess.Detached(ctx), 20*time.Second)
	c.log.WithFields(writeRoutingPlan.LogFields()).WithFields(logrus.Fields{
		"action":     "coordinator_push",
		"duration":   20 * time.Second,
		"level":      level,
		"class":      c.Class,
		"request_id": c.TxID,
	}).Debug("pushing write to resolved replica set")

	// create callback for metrics
	// the use of an immediately invoked function expression (IIFE) captures the start time
	// and returns the actual callback function.
	// The returned function is then called by commitAll once it knows how many
	// replicas have successfully committed
	callback := func() func(successful int, abortErr error) {
		start := time.Now()

		return func(successful int, abortErr error) {
			numReplicas := len(writeRoutingPlan.Replicas())

			if numReplicas == successful {
				c.metrics.IncWritesSucceedAll()
			} else if successful > 0 {
				c.metrics.IncWritesSucceedSome()
			} else if !isLimitOnlyAbort(abortErr) {
				c.metrics.IncWritesFailed()
			}

			c.metrics.ObserveWriteDuration(time.Since(start))
		}
	}()

	nodeCh := c.broadcast(ctxWithTimeout, writeRoutingPlan.HostAddresses(), ask, level)
	commitCh := c.commitAll(context.Background(), nodeCh, com, callback)

	return c.read(level, commitCh, onResult, onFlatten, batchSize), nil
}

// replicaCannotServe reports whether err is a peer's node-not-ready refusal, matched by message
// because the read clients pass it through as text. That node is starting up and will not answer,
// so the read fails over to another replica. Maintenance and a missing class are retried instead:
// a replica behind the schema answers the same unprocessable as a class that does not exist, and
// catches up in less than a retry takes. Maintenance is only ever the wire text of a 418.
// A shard recovering from a peer is dropped too: its copy outlasts the whole retry ladder.
// So is a corrupt segment index: a retry reads the same bytes.
func replicaCannotServe(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrReplicaBooting) || errors.Is(err, ErrReplicaMaintenance) ||
		errors.Is(err, errNotNeeded) || enterrors.IsShardRecovering(err) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, NodeNotReadyMsg) || strings.Contains(msg, LocalIndexNotReadyMsg) ||
		strings.Contains(msg, shardRecoveringMsg) || strings.Contains(msg, corruptIndexMsg)
}

// shardRecoveringMsg is ErrShardRecovering's text, all a remote replica's refusal carries of it.
var shardRecoveringMsg = strings.ToLower(enterrors.ErrShardRecovering.Error())

// errNotNeeded marks the failure of a replica the read can do without, so it is not retried.
var errNotNeeded = errors.New("enough other replicas answered")

var corruptIndexMsg = strings.ToLower(lsmkv.ErrCorruptIndex.Error())

// Pull data from replica depending on consistency level, trying to reach level successful calls
// to op, while cycling through replicas for the coordinator's shard.
//
// Some invariants of this method (some callers depend on these):
// - Try the first fullread op on the directCandidate (if directCandidate is non-empty)
// - Only one successful fullread op will be performed
// - Query level replicas concurrently, and avoid querying more than level unless there are failures
// - Only send up to level messages onto replyCh
// - Only send error messages on replyCh once it's unlikely we'll ever reach level successes
//
// Note that the first retry for a given host, may happen before c.pullBackOff.initial has passed
func (c *coordinator[T, any]) Pull(ctx context.Context,
	cl types.ConsistencyLevel,
	op readOp[T], directCandidate string,
	timeout time.Duration,
) (<-chan Result[T], int, error) {
	options := c.Router.BuildRoutingPlanOptions(c.Shard, c.Shard, cl, directCandidate)
	// Only runs on the node serving an external request, so auto tenant activation applies.
	options.AllowTenantActivation = true
	options.SkipReachabilityCheck = c.skipReachabilityCheck
	readRoutingPlan, err := c.Router.BuildReadRoutingPlan(options)
	if err != nil {
		return nil, 0, fmt.Errorf("%w : class %q shard %q", err, c.Class, c.Shard)
	}
	replyCh, level := c.pull(ctx, readRoutingPlan, op, timeout)
	return replyCh, level, nil
}

// pull is Pull against an already resolved plan, for callers that would
// otherwise have the router resolve the same shard twice. The fullread goes to
// plan.HostAddresses()[0], so a direct candidate must be ordered first.
func (c *coordinator[T, any]) pull(ctx context.Context,
	plan types.ReadRoutingPlan,
	op readOp[T],
	timeout time.Duration,
) (<-chan Result[T], int) {
	level := plan.IntConsistencyLevel
	hosts := plan.HostAddresses()
	replyCh := make(chan Result[T], level)
	f := func() {
		start := time.Now()
		var successful atomic.Int32

		defer func() {
			if int(successful.Load()) == level {
				c.metrics.IncReadsSucceedAll()
			} else if successful.Load() > 0 {
				c.metrics.IncReadsSucceedSome()
			} else {
				c.metrics.IncReadsFailed()
			}

			c.metrics.ObserveReadDuration(time.Since(start))
		}()

		// A not-ready replica is starting up, so retrying it cannot help yet. Drop it and take
		// another. Once every replica has settled, cancelling releases a worker that would
		// otherwise wait on an empty queue.
		candidatesCtx, noCandidatesLeft := context.WithCancel(ctx)
		defer noCandidatesLeft()

		var candidates atomic.Int32
		candidates.Store(int32(len(hosts)))
		// Called once per host that will not be tried again, whether it answered or was dropped.
		hostSettled := func() {
			if candidates.Add(-1) <= 0 {
				noCandidatesLeft()
			}
		}

		hostRetryQueue := make(chan hostRetry, len(hosts))

		// put the "backups/fallbacks" on the retry queue
		for i := level; i < len(hosts); i++ {
			hostRetryQueue <- hostRetry{
				hosts[i],
				backoff.WithContext(utils.NewExponentialBackoff(c.pullBackOffPreInitialInterval, c.pullBackOffMaxElapsedTime), ctx),
			}
		}

		// kick off only level workers so that we avoid querying nodes unnecessarily
		wg := sync.WaitGroup{}
		wg.Add(level)
		for i := 0; i < level; i++ {
			hostIndex := i
			isFullReadWorker := hostIndex == 0 // first worker will perform the fullRead
			workerFunc := func() {
				defer wg.Done()
				workerCtx, workerCancel := context.WithTimeout(candidatesCtx, timeout)
				defer workerCancel()
				// each worker will first try its corresponding host (eg worker0 tries hosts[0],
				// worker1 tries hosts[1], etc). We want the fullRead to be tried on hosts[0]
				// because that will be the direct candidate (if a direct candidate was provided),
				// if we only used the retry queue then we would not have the guarantee that the
				// fullRead will be tried on hosts[0] first.
				resp, err := op(workerCtx, hosts[hostIndex], isFullReadWorker)
				// TODO return retryable info here, for now should be fine since most errors are considered retryable
				// TODO have increasing timeout passed into each op (eg 1s, 2s, 4s, 8s, 16s, 32s, with some max) similar to backoff? future PR? or should we just set timeout once per worker in Pull?
				if err == nil {
					successful.Add(1)
					hostSettled()
					replyCh <- Result[T]{resp, err}
					return
				}
				if replicaCannotServe(err) {
					hostSettled()
				} else {
					// this host failed op on the first try, put it on the retry queue
					select {
					case <-workerCtx.Done():
						replyCh <- Result[T]{Err: workerCtx.Err()}
						return
					default:
						hostRetryQueue <- hostRetry{
							hosts[hostIndex],
							// candidatesCtx, not workerCtx: the backoff belongs to the host, which
							// outlives this worker. Bound to the worker it dies when that worker
							// returns, and the next one gets backoff.Stop on its first failure.
							backoff.WithContext(utils.NewExponentialBackoff(c.pullBackOffPreInitialInterval, c.pullBackOffMaxElapsedTime), candidatesCtx),
						}
					}
				}

				// let's fallback to the backups in the retry queue
				for {
					var hr hostRetry
					select {
					case <-workerCtx.Done():
						replyCh <- Result[T]{resp, err}
						return
					case hr = <-hostRetryQueue:
					}

					resp, err = op(workerCtx, hr.host, isFullReadWorker)
					if err == nil {
						successful.Add(1)
						hostSettled()
						replyCh <- Result[T]{resp, err}
						return
					}
					if replicaCannotServe(err) {
						hostSettled()
						continue
					}

					nextBackOff := hr.currentBackOff.NextBackOff()
					if nextBackOff == backoff.Stop {
						// this host has run out of retries, send the result and note that
						// we have the worker exit here with the assumption that once we've reached
						// this many failures for this host, we've tried all other hosts enough
						// that we're not going to reach level successes
						replyCh <- Result[T]{resp, err}
						return
					}

					timer := time.NewTimer(nextBackOff)
					select {
					case <-workerCtx.Done():
						timer.Stop()
						replyCh <- Result[T]{resp, err}
						return
					case <-timer.C:
						hostRetryQueue <- hostRetry{hr.host, hr.currentBackOff}
					}
					timer.Stop()
				}
			}
			enterrors.GoWrapper(workerFunc, c.log)
		}
		wg.Wait()
		// callers of this function rely on replyCh being closed
		close(replyCh)
	}
	enterrors.GoWrapper(f, c.log)

	return replyCh, level
}

// hostRetry tracks how long we should wait to retry this host again
type hostRetry struct {
	host           string
	currentBackOff backoff.BackOff
}

// annotateReplicaErr prefixes err with the replica identifier when
// replica is non-empty.  It returns err unchanged when no identifier is
// available so that an empty prefix is never emitted.
func annotateReplicaErr(replica string, err error) error {
	if replica == "" {
		return err
	}
	return fmt.Errorf("replica %q: %w", replica, err)
}

// limitRefusalLogThrottle is shared by every coordinator, so a replica refusing
// writes to a shard at its object cap warns once per window.
var limitRefusalLogThrottle = NewLogThrottle(time.Minute)

// prepareAbortError is the error broadcast sends when too few replicas
// prepared. Its Unwrap returns err alone, so errors.As never finds limit.
type prepareAbortError struct {
	err error
	// limit is the error Replicator.PutObject{,s} hand the client, set when the
	// limit refusals alone made the consistency level unreachable.
	limit *usagelimits.LimitExceededError
	// limitOnly is set when every failed prepare was a limit refusal, so no
	// replica failed.
	limitOnly bool
}

func (e *prepareAbortError) Error() string { return e.err.Error() }

func (e *prepareAbortError) Unwrap() error { return e.err }

// isLimitOnlyAbort reports whether err is a prepare abort whose every failed
// prepare was a limit refusal.
func isLimitOnlyAbort(err error) bool {
	var abort *prepareAbortError
	return errors.As(err, &abort) && abort.limitOnly
}

// limitAbort returns the limit error of a prepare abort the limit refusals
// alone caused, and nil for any other err.
func limitAbort(err error) *usagelimits.LimitExceededError {
	var abort *prepareAbortError
	if errors.As(err, &abort) {
		return abort.limit
	}
	return nil
}

// isLimitRefusal reports whether a replica refused the prepare at its object cap.
func isLimitRefusal(err error) bool {
	var replicaErr *replicaerrors.Error
	return errors.As(err, &replicaErr) && replicaErr.Code == replicaerrors.StatusUsageLimitExceeded
}

// limitFromRefusal decodes the limit error a refusing replica sent as its
// message, and returns nil where the message is no limit body.
func limitFromRefusal(err error) *usagelimits.LimitExceededError {
	var replicaErr *replicaerrors.Error
	if !errors.As(err, &replicaErr) {
		return nil
	}
	limit, ok := usagelimits.FromBodyJSON([]byte(replicaErr.Msg))
	if !ok {
		return nil
	}
	return limit
}

// logLimitRefusals logs each replica that refused the prepare at its object
// cap. It warns where levelMet, because that replica falls behind the others,
// and logs at Debug where the write aborts and the client's error carries it.
func (c *coordinator[T, R]) logLimitRefusals(refusals []Result[string], levelMet bool) {
	for _, r := range refusals {
		log := c.log.WithFields(logrus.Fields{"op": "broadcast", "class": c.Class, "shard": c.Shard, "replica": r.Value})
		if !levelMet {
			log.Debugf("replica refused the write at its object cap: %v", r.Err)
			continue
		}
		ok, suppressed := limitRefusalLogThrottle.Allow(c.Class + "\x00" + c.Shard + "\x00" + r.Value)
		if !ok {
			log.Debugf("replica refused a write the other replicas commit, at its object cap: %v", r.Err)
			continue
		}
		if suppressed > 0 {
			log = log.WithField("suppressed", suppressed)
		}
		log.Warnf("replica refused a write the other replicas commit, at its object cap: %v", r.Err)
	}
}
