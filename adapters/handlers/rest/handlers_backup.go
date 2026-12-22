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

package rest

import (
	"errors"
	"fmt"

	"github.com/go-openapi/runtime/middleware"
	"github.com/go-openapi/strfmt"
	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/adapters/handlers/rest/operations"
	"github.com/weaviate/weaviate/adapters/handlers/rest/operations/backups"
	"github.com/weaviate/weaviate/entities/backup"
	"github.com/weaviate/weaviate/entities/models"
	authzerrors "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	"github.com/weaviate/weaviate/usecases/auth/authorization/rbac/rbacconf"
	ubak "github.com/weaviate/weaviate/usecases/backup"
	"github.com/weaviate/weaviate/usecases/license"
	"github.com/weaviate/weaviate/usecases/monitoring"
)

type backupHandlers struct {
	manager             *ubak.Scheduler
	metricRequestsTotal restApiRequestsTotal
	rbacConfig          rbacconf.Config
	logger              logrus.FieldLogger
}

// isRequestFromRootUser reports whether the principal is a configured root
// user (or member of a root group). The base backup ID is only exposed to
// root users.
func (s *backupHandlers) isRequestFromRootUser(principal *models.Principal) bool {
	if principal == nil {
		return false
	}
	return s.rbacConfig.IsRootUser(principal.Username, principal.Groups)
}

// compressionFromBCfg transforms model backup config to a backup compression config
func compressionFromBCfg(cfg *models.BackupConfig) ubak.Compression {
	if cfg != nil {
		if cfg.CPUPercentage == 0 {
			cfg.CPUPercentage = ubak.DefaultCPUPercentage
		}

		if cfg.CompressionLevel == "" {
			cfg.CompressionLevel = models.BackupConfigCompressionLevelDefaultCompression
		}

		return ubak.Compression{
			CPUPercentage: int(cfg.CPUPercentage),
			Level:         parseCompressionLevel(cfg.CompressionLevel),
		}
	}

	return ubak.Compression{
		Level:         ubak.GzipDefaultCompression,
		CPUPercentage: ubak.DefaultCPUPercentage,
	}
}

func compressionFromRCfg(cfg *models.RestoreConfig) ubak.Compression {
	if cfg != nil {
		if cfg.CPUPercentage == 0 {
			cfg.CPUPercentage = ubak.DefaultCPUPercentage
		}

		return ubak.Compression{
			CPUPercentage: int(cfg.CPUPercentage),
			Level:         ubak.GzipDefaultCompression,
		}
	}

	return ubak.Compression{
		Level:         ubak.GzipDefaultCompression,
		CPUPercentage: ubak.DefaultCPUPercentage,
	}
}

func parseCompressionLevel(l string) ubak.CompressionLevel {
	switch l {
	case models.BackupConfigCompressionLevelBestSpeed:
		return ubak.GzipBestSpeed
	case models.BackupConfigCompressionLevelBestCompression:
		return ubak.GzipBestCompression
	case models.BackupConfigCompressionLevelZstdBestSpeed:
		return ubak.ZstdBestSpeed
	case models.BackupConfigCompressionLevelZstdDefaultCompression:
		return ubak.ZstdDefaultCompression
	case models.BackupConfigCompressionLevelZstdBestCompression:
		return ubak.ZstdBestCompression
	case models.BackupConfigCompressionLevelNoCompression:
		return ubak.NoCompression
	default:
		return ubak.GzipDefaultCompression
	}
}

func (s *backupHandlers) createBackup(params backups.BackupsCreateParams,
	principal *models.Principal,
) middleware.Responder {
	overrideBucket := ""
	overridePath := ""
	dedupeReplicas := false
	dedupeConvergenceTimeoutSeconds := 0
	if params.Body.Config != nil {
		overrideBucket = params.Body.Config.Bucket
		overridePath = params.Body.Config.Path
		dedupeReplicas = params.Body.Config.DedupeReplicas
		dedupeConvergenceTimeoutSeconds = int(params.Body.Config.DedupeConvergenceTimeoutSeconds)
	}
	baseBackupID := ""
	if params.Body.IncrementalBaseBackupID != nil {
		baseBackupID = *params.Body.IncrementalBaseBackupID
	}
	if params.Body.ID == baseBackupID {
		return backups.NewBackupsCreateInternalServerError().
			WithPayload(errPayloadFromSingleErr(principal, fmt.Errorf("base backup cannot be the same as the new backup ID: %s", baseBackupID)))
	}

	meta, err := s.manager.Backup(params.HTTPRequest.Context(), principal, &ubak.BackupRequest{
		ID:                              params.Body.ID,
		Backend:                         params.Backend,
		Bucket:                          overrideBucket,
		Path:                            overridePath,
		Include:                         params.Body.Include,
		Exclude:                         params.Body.Exclude,
		IncludeUsers:                    params.Body.IncludeUsers,
		IncludeRoles:                    params.Body.IncludeRoles,
		Compression:                     compressionFromBCfg(params.Body.Config),
		BaseBackupID:                    baseBackupID,
		DedupeReplicas:                  dedupeReplicas,
		DedupeConvergenceTimeoutSeconds: dedupeConvergenceTimeoutSeconds,
	})
	if err != nil {
		s.metricRequestsTotal.logError("", err)
		switch {
		case errors.As(err, &authzerrors.Forbidden{}):
			return backups.NewBackupsCreateForbidden().
				WithPayload(backupCreateErrPayload(principal, err))
		case errors.As(err, &backup.ErrUnprocessable{}):
			return backups.NewBackupsCreateUnprocessableEntity().
				WithPayload(errPayloadFromSingleErr(principal, err))
		default:
			return backups.NewBackupsCreateInternalServerError().
				WithPayload(errPayloadFromSingleErr(principal, err))
		}
	}

	s.metricRequestsTotal.logOk("")
	return backups.NewBackupsCreateOK().WithPayload(meta)
}

// backupCreateErrPayload renders err, pointing a license refusal at the Enterprise docs; the URL is added after the namespace strip, which would cut it for a namespace named like its scheme.
func backupCreateErrPayload(principal *models.Principal, err error) *models.ErrorResponse {
	payload := errPayloadFromSingleErr(principal, err)
	if errors.Is(err, license.ErrRequired) {
		for _, item := range payload.Error {
			item.Message += ", see " + license.EnterpriseDocsURL
		}
	}
	return payload
}

func (s *backupHandlers) createBackupStatus(params backups.BackupsCreateStatusParams,
	principal *models.Principal,
) middleware.Responder {
	overrideBucket := ""
	if params.Bucket != nil {
		overrideBucket = *params.Bucket
	}
	overridePath := ""
	if params.Path != nil {
		overridePath = *params.Path
	}
	status, err := s.manager.BackupStatus(params.HTTPRequest.Context(), principal, params.Backend, params.ID, overrideBucket, overridePath)
	if err != nil {
		s.metricRequestsTotal.logError("", err)
		switch {
		case errors.As(err, &authzerrors.Forbidden{}):
			return backups.NewBackupsCreateStatusForbidden().
				WithPayload(errPayloadFromSingleErr(principal, err))
		case errors.As(err, &backup.ErrUnprocessable{}):
			return backups.NewBackupsCreateStatusUnprocessableEntity().
				WithPayload(errPayloadFromSingleErr(principal, err))
		case errors.As(err, &backup.ErrNotFound{}):
			return backups.NewBackupsCreateStatusNotFound().
				WithPayload(errPayloadFromSingleErr(principal, err))
		default:
			return backups.NewBackupsCreateStatusInternalServerError().
				WithPayload(errPayloadFromSingleErr(principal, err))
		}
	}

	strStatus := string(status.Status)
	payload := models.BackupCreateStatusResponse{
		Status:      &strStatus,
		ID:          params.ID,
		Path:        status.Path,
		Backend:     params.Backend,
		Error:       status.Err,
		StartedAt:   strfmt.DateTime(status.StartedAt.UTC()),
		CompletedAt: strfmt.DateTime(status.CompletedAt.UTC()),
		Size:        status.Size,
	}
	if s.isRequestFromRootUser(principal) {
		payload.IncrementalBaseBackupID = status.BaseBackupID
	}
	s.metricRequestsTotal.logOk("")
	return backups.NewBackupsCreateStatusOK().WithPayload(&payload)
}

func (s *backupHandlers) restoreBackup(params backups.BackupsRestoreParams,
	principal *models.Principal,
) middleware.Responder {
	bucket := ""
	path := ""
	roleOption := models.RestoreConfigRolesOptionsNoRestore
	userOption := models.RestoreConfigUsersOptionsNoRestore
	if params.Body.Config != nil {
		bucket = params.Body.Config.Bucket
		path = params.Body.Config.Path
		if params.Body.Config.RolesOptions != nil {
			roleOption = *params.Body.Config.RolesOptions
		}
		if params.Body.Config.UsersOptions != nil {
			userOption = *params.Body.Config.UsersOptions
		}
	}
	meta, err := s.manager.Restore(params.HTTPRequest.Context(), principal, &ubak.BackupRequest{
		ID:                params.ID,
		Backend:           params.Backend,
		Include:           params.Body.Include,
		Exclude:           params.Body.Exclude,
		NodeMapping:       params.Body.NodeMapping,
		Compression:       compressionFromRCfg(params.Body.Config),
		Bucket:            bucket,
		Path:              path,
		RbacRestoreOption: roleOption,
		UserRestoreOption: userOption,
	}, params.Body.OverwriteAlias)
	if err != nil {
		s.metricRequestsTotal.logError("", err)
		s.logger.WithError(err).WithField("id", params.ID).
			WithField("backend", params.Backend).
			WithField("bucket", bucket).WithField("path", path).
			Warn("failed to restore backup")
		switch {
		case errors.As(err, &authzerrors.Forbidden{}):
			return backups.NewBackupsRestoreForbidden().
				WithPayload(errPayloadFromSingleErr(principal, err))
		case errors.As(err, &backup.ErrNotFound{}):
			return backups.NewBackupsRestoreNotFound().
				WithPayload(errPayloadFromSingleErr(principal, err))
		case errors.As(err, &backup.ErrUnprocessable{}):
			return backups.NewBackupsRestoreUnprocessableEntity().
				WithPayload(errPayloadFromSingleErr(principal, err))
		default:
			return backups.NewBackupsRestoreInternalServerError().
				WithPayload(errPayloadFromSingleErr(principal, err))
		}
	}

	s.metricRequestsTotal.logOk("")
	return backups.NewBackupsRestoreOK().WithPayload(meta)
}

func (s *backupHandlers) restoreBackupStatus(params backups.BackupsRestoreStatusParams,
	principal *models.Principal,
) middleware.Responder {
	var overrideBucket string
	if params.Bucket != nil {
		overrideBucket = *params.Bucket
	}
	var overridePath string
	if params.Path != nil {
		overridePath = *params.Path
	}
	status, err := s.manager.RestorationStatus(
		params.HTTPRequest.Context(), principal, params.Backend, params.ID, overrideBucket, overridePath,
	)
	if err != nil {
		s.metricRequestsTotal.logError("", err)
		switch {
		case errors.As(err, &authzerrors.Forbidden{}):
			return backups.NewBackupsRestoreStatusForbidden().
				WithPayload(errPayloadFromSingleErr(principal, err))
		case errors.As(err, &backup.ErrUnprocessable{}):
			return backups.NewBackupsRestoreStatusUnprocessableEntity().
				WithPayload(errPayloadFromSingleErr(principal, err))
		case errors.As(err, &backup.ErrNotFound{}):
			return backups.NewBackupsRestoreStatusNotFound().
				WithPayload(errPayloadFromSingleErr(principal, err))
		default:
			return backups.NewBackupsRestoreStatusInternalServerError().
				WithPayload(errPayloadFromSingleErr(principal, err))
		}
	}
	strStatus := string(status.Status)
	payload := models.BackupRestoreStatusResponse{
		Status:      &strStatus,
		ID:          params.ID,
		Path:        status.Path,
		Backend:     params.Backend,
		Error:       status.Err,
		StartedAt:   strfmt.DateTime(status.StartedAt.UTC()),
		CompletedAt: strfmt.DateTime(status.CompletedAt.UTC()),
		Size:        status.Size,
	}
	s.metricRequestsTotal.logOk("")
	return backups.NewBackupsRestoreStatusOK().WithPayload(&payload)
}

func (s *backupHandlers) cancel(params backups.BackupsCancelParams,
	principal *models.Principal,
) middleware.Responder {
	overrideBucket := ""
	if params.Bucket != nil {
		overrideBucket = *params.Bucket
	}
	overridePath := ""
	if params.Path != nil {
		overridePath = *params.Path
	}
	err := s.manager.Cancel(params.HTTPRequest.Context(), principal, params.Backend, params.ID, overrideBucket, overridePath)
	if err != nil {
		s.metricRequestsTotal.logError("", err)
		switch {
		case errors.As(err, &authzerrors.Forbidden{}):
			return backups.NewBackupsCancelForbidden().
				WithPayload(errPayloadFromSingleErr(principal, err))
		case errors.As(err, &backup.ErrUnprocessable{}):
			return backups.NewBackupsCancelUnprocessableEntity().
				WithPayload(errPayloadFromSingleErr(principal, err))
		default:
			return backups.NewBackupsCancelInternalServerError().
				WithPayload(errPayloadFromSingleErr(principal, err))
		}
	}

	s.metricRequestsTotal.logOk("")
	return backups.NewBackupsCancelNoContent()
}

func (s *backupHandlers) cancelRestore(params backups.BackupsRestoreCancelParams,
	principal *models.Principal,
) middleware.Responder {
	overrideBucket := ""
	if params.Bucket != nil {
		overrideBucket = *params.Bucket
	}
	overridePath := ""
	if params.Path != nil {
		overridePath = *params.Path
	}
	err := s.manager.CancelRestore(params.HTTPRequest.Context(), principal, params.Backend, params.ID, overrideBucket, overridePath)
	if err != nil {
		s.metricRequestsTotal.logError("", err)
		switch {
		case errors.As(err, &authzerrors.Forbidden{}):
			return backups.NewBackupsRestoreCancelForbidden().
				WithPayload(errPayloadFromSingleErr(principal, err))
		case errors.As(err, &backup.ErrUnprocessable{}):
			return backups.NewBackupsRestoreCancelUnprocessableEntity().
				WithPayload(errPayloadFromSingleErr(principal, err))
		default:
			return backups.NewBackupsRestoreCancelInternalServerError().
				WithPayload(errPayloadFromSingleErr(principal, err))
		}
	}

	s.metricRequestsTotal.logOk("")
	return backups.NewBackupsRestoreCancelNoContent()
}

func (s *backupHandlers) list(params backups.BackupsListParams,
	principal *models.Principal,
) middleware.Responder {
	payload, err := s.manager.List(
		params.HTTPRequest.Context(), principal, params.Backend, params.Order,
		s.isRequestFromRootUser(principal),
	)
	if err != nil {
		s.metricRequestsTotal.logError("", err)
		switch {
		case errors.As(err, &authzerrors.Forbidden{}):
			return backups.NewBackupsListForbidden().
				WithPayload(errPayloadFromSingleErr(principal, err))
		case errors.As(err, &backup.ErrUnprocessable{}):
			return backups.NewBackupsListUnprocessableEntity().
				WithPayload(errPayloadFromSingleErr(principal, err))
		default:
			return backups.NewBackupsListInternalServerError().
				WithPayload(errPayloadFromSingleErr(principal, err))
		}
	}

	s.metricRequestsTotal.logOk("")
	return backups.NewBackupsListOK().WithPayload(*payload)
}

func setupBackupHandlers(api *operations.WeaviateAPI,
	scheduler *ubak.Scheduler, rbacConfig rbacconf.Config,
	metrics *monitoring.PrometheusMetrics, logger logrus.FieldLogger,
) {
	h := &backupHandlers{scheduler, newBackupRequestsTotal(metrics, logger), rbacConfig, logger}
	api.BackupsBackupsCreateHandler = backups.
		BackupsCreateHandlerFunc(h.createBackup)
	api.BackupsBackupsCreateStatusHandler = backups.
		BackupsCreateStatusHandlerFunc(h.createBackupStatus)
	api.BackupsBackupsRestoreHandler = backups.
		BackupsRestoreHandlerFunc(h.restoreBackup)
	api.BackupsBackupsRestoreStatusHandler = backups.
		BackupsRestoreStatusHandlerFunc(h.restoreBackupStatus)
	api.BackupsBackupsCancelHandler = backups.BackupsCancelHandlerFunc(h.cancel)
	api.BackupsBackupsRestoreCancelHandler = backups.BackupsRestoreCancelHandlerFunc(h.cancelRestore)
	api.BackupsBackupsListHandler = backups.BackupsListHandlerFunc(h.list)
}

type backupRequestsTotal struct {
	*restApiRequestsTotalImpl
}

func newBackupRequestsTotal(metrics *monitoring.PrometheusMetrics, logger logrus.FieldLogger) restApiRequestsTotal {
	return &backupRequestsTotal{
		restApiRequestsTotalImpl: &restApiRequestsTotalImpl{newRequestsTotalMetric(metrics, "rest"), "rest", "backup", logger},
	}
}

func (e *backupRequestsTotal) logError(className string, err error) {
	switch {
	case errors.As(err, &authzerrors.Forbidden{}):
		e.logUserError(className)
	case errors.As(err, &backup.ErrUnprocessable{}) || errors.As(err, &backup.ErrNotFound{}):
		e.logUserError(className)
	default:
		e.logServerError(className, err)
	}
}
