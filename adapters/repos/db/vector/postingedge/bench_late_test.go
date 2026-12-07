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

//go:build postingedgebench

package postingedge

import "os"

// The two parts of the step 2 of the windows (persistent_late.go) for the
// harness of the measures (TestHeal1MGrow): its expConfigure calls
// lateConfigure with the config of the index, and its expRecord lateRecord.
// Without either variable the late delivery is on and the late split off, as
// a Persistent opens.
//
//	PE_NO_LATE_DELIVERY=1  a batch writes its record with the index held, in
//	                       holds of applyChunk inserts, and its postings
//	                       split in its holds, as before the step 2
//	                       (noLateDelivery; the late split goes with it)
//	PE_LATE_SPLIT=1        a posting a batch that delivers late takes past
//	                       its threshold is split after the batch, and
//	                       published a batch later (lateSplit)
//
// The clocks of the batches (PE_BATCH_CLOCKS) tell, besides the phases, the
// time the batches held the index for writing (heldNs) over the plans they
// applied (plans), and the time they took to deliver after letting it go
// (deliverNs, deliveries).

// lateConfigure reads the two variables into the config of the index.
func lateConfigure(cfg *PersistentConfig) {
	cfg.noLateDelivery = os.Getenv("PE_NO_LATE_DELIVERY") != ""
	cfg.lateSplit = os.Getenv("PE_LATE_SPLIT") != ""
}

// lateRecord leaves the parts the index was opened with in the extra of the
// result.
func lateRecord(extra map[string]any, cfg *PersistentConfig) {
	extra["lateDelivery"] = !cfg.noLateDelivery
	extra["lateSplit"] = !cfg.noLateDelivery && cfg.lateSplit
}
