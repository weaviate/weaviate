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
	"context"
	"fmt"
	"strings"

	"github.com/sirupsen/logrus"

	"github.com/weaviate/weaviate/entities/models"
	"github.com/weaviate/weaviate/usecases/auth/authorization"
	"github.com/weaviate/weaviate/usecases/auth/authorization/conv"
	"github.com/weaviate/weaviate/usecases/auth/authorization/errors"
	usecasesNamespaces "github.com/weaviate/weaviate/usecases/namespaces"
	"github.com/weaviate/weaviate/usecases/schema/namespacing"
)

const AuditLogVersion = 2

// auditFields produces the per-request audit log fields shared between
// Authorize and FilterAuthorizedResources. On namespace enabled clusters it adds
// either namespace=<short> for namespace-bound principals or
// global_operator=true for operator-level principals; NS-disabled clusters
// emit neither field.
func (m *Manager) auditFields(principal *models.Principal) logrus.Fields {
	f := logrus.Fields{
		"action":           "authorize",
		"user":             principal.Username,
		"component":        authorization.ComponentName,
		"rbac_log_version": AuditLogVersion,
	}
	if m.namespacesEnabled {
		switch {
		case principal.IsGlobalOperator:
			f["global_operator"] = true
		case principal.Namespace != "":
			f["namespace"] = principal.Namespace
		default:
			// Producer drift: principal carries neither a namespace nor the
			// operator flag. Label it unclassified rather than operator, and warn.
			m.logger.WithField("user", principal.Username).
				Warn("rbac: principal missing namespace and global-operator classification on namespace-enabled cluster")
			f["unclassified"] = true
		}
	}
	return f
}

func (m *Manager) authorize(ctx context.Context, principal *models.Principal, verb string, skipAudit bool, resources ...string) error {
	if principal == nil {
		return fmt.Errorf("rbac: %w", errors.NewUnauthenticated())
	}

	if len(resources) == 0 {
		return fmt.Errorf("at least 1 resource is required")
	}

	logger := m.auditLogger(ctx, principal, verb, "authorize")

	// Create a map to aggregate resources and their counts while preserving order
	resourceCounts := make(map[string]int)
	var uniqueResources []string
	for _, resource := range resources {
		if _, exists := resourceCounts[resource]; !exists {
			uniqueResources = append(uniqueResources, resource)
		}
		resourceCounts[resource]++
	}
	permResults := make([]logrus.Fields, 0, len(uniqueResources))

	cover := authorization.IsCover(ctx)
	for _, resource := range uniqueResources {
		request := resource
		if cover {
			request = resource + coverSuffix
		}
		var allowed bool
		var err error
		// A forged cover suffix would match as the name before it.
		if strings.IndexByte(resource, 0) < 0 {
			allowed, err = m.checkPermissions(principal, request, verb)
		}
		if err != nil {
			logger.WithField("resource", resource).Errorf("failed to enforce policy: %v", err)
			return enforceError(err)
		}

		perm, err := conv.PathToPermission(verb, resource)
		if err != nil {
			return fmt.Errorf("rbac: %w", err)
		}

		if allowed {
			permResults = append(permResults, logrus.Fields{
				"resource": prettyPermissionsResources(principal, perm),
				"results":  prettyStatus(allowed),
			})
		}

		if !allowed {
			if !skipAudit {
				logDenial(logger, principal, perm, permResults)
			}
			return fmt.Errorf("rbac: %w", errors.NewForbidden(principal, prettyPermissionsActions(perm), prettyPermissionsResources(principal, perm)))
		}
	}

	// Log all results at once if audit is enabled
	if !skipAudit {
		logger.WithField("permissions", permResults).Info()
	}

	return nil
}

// auditLogger returns the log entry that carries one request's audit lines:
// the principal's fields, the verb, the mode, and the request's source.
func (m *Manager) auditLogger(ctx context.Context, principal *models.Principal, verb, mode string) *logrus.Entry {
	logger := m.logger.
		WithFields(m.auditFields(principal)).
		WithField("request_action", verb).
		WithField("audit_mode", mode)
	if !m.rbacConf.IpInAuditDisabled {
		sourceIp := ctx.Value("sourceIp")
		logger = logger.WithField("source_ip", sourceIp)
	}
	if clientIdentifier, _ := ctx.Value("clientIdentifier").(string); clientIdentifier != "" {
		logger = logger.WithField("client_identifier", clientIdentifier)
	}

	if len(principal.Groups) > 0 {
		logger = logger.WithField("groups", principal.Groups)
	}
	return logger
}

// logDenial writes the audit log's denial line for perm. permitted lists the
// resources of the same request that were allowed before the denial.
func logDenial(logger *logrus.Entry, principal *models.Principal, perm *models.Permission, permitted []logrus.Fields) {
	logger.WithFields(logrus.Fields{
		"resource":    prettyPermissionsResources(principal, perm),
		"perm":        prettyPermissionsActions(perm),
		"permissions": permitted,
	}).Error("authorization denied")
}

// AuditDenial writes the denial line Authorize writes when it refuses verb on resource.
func (m *Manager) AuditDenial(ctx context.Context, principal *models.Principal, verb, resource string) error {
	if principal == nil {
		return fmt.Errorf("rbac: %w", errors.NewUnauthenticated())
	}
	perm, err := conv.PathToPermission(verb, resource)
	if err != nil {
		return fmt.Errorf("rbac: %w", err)
	}
	logDenial(m.auditLogger(ctx, principal, verb, "authorize"), principal, perm, []logrus.Fields{})
	return nil
}

// enforceError cuts err to its first line for the API response, dropping the
// goroutine stack casbin appends when a stored pattern panics its matcher.
func enforceError(err error) error {
	msg, _, _ := strings.Cut(err.Error(), "\n")
	return fmt.Errorf("rbac: enforce policy: %s", msg)
}

// Authorize verify if the user has access to a resource to do specific action
func (m *Manager) Authorize(ctx context.Context, principal *models.Principal, verb string, resources ...string) error {
	return m.authorize(ctx, principal, verb, false, resources...)
}

// AuthorizeAndRequireActiveNamespace verifies access as Authorize does, then
// refuses when class's namespace is not active.
func (m *Manager) AuthorizeAndRequireActiveNamespace(ctx context.Context, principal *models.Principal, verb string, class string, resources ...string) error {
	if err := m.Authorize(ctx, principal, verb, resources...); err != nil {
		return err
	}
	if !m.namespacesEnabled {
		return nil
	}
	namespace := namespacing.NamespaceFromQualified(class)
	if namespace == "" {
		// An unnamespaced collection gets here, and so does a name its call site
		// never qualified.
		m.logger.WithFields(m.auditFields(principal)).
			WithField("class", class).
			WithField("request_action", verb).
			Warn("rbac: class carries no namespace, so its namespace state was not checked")
	}
	if err := usecasesNamespaces.RequireActive(m.namespaces, namespace); err != nil {
		// Authorize has already logged this request as allowed, so this line is the
		// only record that the namespace refused it.
		m.logger.WithFields(m.auditFields(principal)).
			WithField("class", class).
			WithField("request_action", verb).
			Infof("rbac: namespace refused the request: %v", err)
		return err
	}
	return nil
}

// AuthorizeSilent verify if the user has access to a resource to do specific action without audit logs
// to be used internally
func (m *Manager) AuthorizeSilent(ctx context.Context, principal *models.Principal, verb string, resources ...string) error {
	return m.authorize(ctx, principal, verb, true, resources...)
}

// FilterAuthorizedResources authorize the passed resources with best effort approach, it will return
// list of allowed resources, if none, it will return an empty slice
func (m *Manager) FilterAuthorizedResources(ctx context.Context, principal *models.Principal, verb string, resources ...string) ([]string, error) {
	if principal == nil {
		return nil, errors.NewUnauthenticated()
	}

	if len(resources) == 0 {
		return nil, fmt.Errorf("at least 1 resource is required")
	}

	logger := m.auditLogger(ctx, principal, verb, "filter")

	allowedResources := make([]string, 0, len(resources))

	// Create a map to aggregate resources and their counts while preserving order
	resourceCounts := make(map[string]int)
	var uniqueResources []string
	for _, resource := range resources {
		if _, exists := resourceCounts[resource]; !exists {
			uniqueResources = append(uniqueResources, resource)
		}
		resourceCounts[resource]++
	}

	permResults := make([]logrus.Fields, 0, len(uniqueResources))

	for _, resource := range uniqueResources {
		// A forged cover suffix would match as the name before it.
		if strings.IndexByte(resource, 0) >= 0 {
			continue
		}
		allowed, err := m.checkPermissions(principal, resource, verb)
		if err != nil {
			logger.WithField("resource", resource).Errorf("failed to enforce policy: %v", err)
			return nil, enforceError(err)
		}

		if allowed {
			perm, err := conv.PathToPermission(verb, resource)
			if err != nil {
				return nil, err
			}

			permResults = append(permResults, logrus.Fields{
				"resource": prettyPermissionsResources(principal, perm),
				"results":  prettyStatus(allowed),
			})
			allowedResources = append(allowedResources, resource)
		}
	}

	logger.WithField("permissions", permResults).Info()
	return allowedResources, nil
}
