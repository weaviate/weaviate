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

package rbac

import (
	"os"

	"github.com/casbin/casbin/v2/model"
	fileadapter "github.com/casbin/casbin/v2/persist/file-adapter"

	"github.com/weaviate/weaviate/entities/diskio"
)

// policyFileAdapter is casbin's file adapter, except that SavePolicy writes a
// temporary file and renames it over the policy file. casbin's own SavePolicy
// truncates the file first, so a crash or failed write leaves it empty, and an
// empty file loads without error as a store without roles.
type policyFileAdapter struct {
	*fileadapter.Adapter
	path string
}

func newPolicyFileAdapter(path string) *policyFileAdapter {
	return &policyFileAdapter{Adapter: fileadapter.NewAdapter(path), path: path}
}

func (a *policyFileAdapter) SavePolicy(m model.Model) error {
	tmp := a.path + ".tmp"
	if err := a.writeTemp(tmp, m); err != nil {
		os.Remove(tmp)
		return err
	}
	return diskio.RenameAndSync(tmp, a.path)
}

func (a *policyFileAdapter) writeTemp(tmp string, m model.Model) error {
	if err := fileadapter.NewAdapter(tmp).SavePolicy(m); err != nil {
		return err
	}
	if info, err := os.Stat(a.path); err == nil {
		if err := os.Chmod(tmp, info.Mode().Perm()); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	return diskio.Fsync(tmp)
}
