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

// auditFields builds the audit log fields of one authorization request. On a
// namespace-enabled cluster it adds global_operator=true or namespace=<short>,
// or unclassified=true for a principal failing namespacing.IsClassified.
func (m *Manager) auditFields(principal *models.Principal) logrus.Fields {
	f := logrus.Fields{
		"action":           "authorize",
		"user":             principal.Username,
		"component":        authorization.ComponentName,
		"rbac_log_version": AuditLogVersion,
	}
	if m.namespacesEnabled {
		switch {
		case !namespacing.IsClassified(principal):
			m.logger.WithField("user", principal.Username).
				Warn("rbac: principal is not exactly one of namespace-confined and global operator on namespace-enabled cluster")
			f["unclassified"] = true
		case principal.IsGlobalOperator:
			f["global_operator"] = true
		default:
			f["namespace"] = principal.Namespace
		}
	}
	return f
}

// requestFields adds the request's verb, mode, source IP, client and groups to auditFields.
func (m *Manager) requestFields(ctx context.Context, principal *models.Principal, verb, auditMode string) logrus.Fields {
	f := m.auditFields(principal)
	f["request_action"] = verb
	f["audit_mode"] = auditMode
	if !m.rbacConf.IpInAuditDisabled {
		f["source_ip"] = ctx.Value("sourceIp")
	}
	if clientIdentifier, _ := ctx.Value("clientIdentifier").(string); clientIdentifier != "" {
		f["client_identifier"] = clientIdentifier
	}
	if len(principal.Groups) > 0 {
		f["groups"] = principal.Groups
	}
	return f
}

// allowLogger returns m.auditLogger for a global operator on a namespace-enabled
// cluster, so LOG_LEVEL cannot drop its allows. Other allows stay on m.logger.
// Every request writes one, and with namespaces disabled every static API key
// is a global operator.
func (m *Manager) allowLogger(principal *models.Principal) logrus.FieldLogger {
	if m.namespacesEnabled && principal.IsGlobalOperator {
		return m.auditLogger
	}
	return m.logger
}

func (m *Manager) authorize(ctx context.Context, principal *models.Principal, verb string, skipAudit bool, resources ...string) error {
	if principal == nil {
		return fmt.Errorf("rbac: %w", errors.NewUnauthenticated())
	}

	if len(resources) == 0 {
		return fmt.Errorf("at least 1 resource is required")
	}

	fields := m.requestFields(ctx, principal, verb, "authorize")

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
			m.auditLogger.WithFields(fields).WithField("resource", resource).Errorf("failed to enforce policy: %v", err)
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
				m.logDenial(fields, principal, perm, permResults)
			}
			return fmt.Errorf("rbac: %w", errors.NewForbidden(principal, prettyPermissionsActions(perm), prettyPermissionsResources(principal, perm)))
		}
	}

	// Log all results at once if audit is enabled
	if !skipAudit {
		m.allowLogger(principal).WithFields(fields).WithField("permissions", permResults).Info()
	}

	return nil
}

// logDenial writes the audit log's denial line for perm. fields are the request's
// requestFields. permitted lists the resources of the same request that were
// allowed before the denial.
func (m *Manager) logDenial(fields logrus.Fields, principal *models.Principal, perm *models.Permission, permitted []logrus.Fields) {
	m.auditLogger.WithFields(fields).WithFields(logrus.Fields{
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
	m.logDenial(m.requestFields(ctx, principal, verb, "authorize"), principal, perm, []logrus.Fields{})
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
		m.auditLogger.WithFields(m.requestFields(ctx, principal, verb, "authorize")).
			WithField("class", class).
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

	fields := m.requestFields(ctx, principal, verb, "filter")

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

	cover := authorization.IsCover(ctx)
	for _, resource := range uniqueResources {
		// A forged cover suffix would match as the name before it.
		if strings.IndexByte(resource, 0) >= 0 {
			continue
		}
		request := resource
		if cover {
			request = resource + coverSuffix
		}
		allowed, err := m.checkPermissions(principal, request, verb)
		if err != nil {
			m.auditLogger.WithFields(fields).WithField("resource", resource).Errorf("failed to enforce policy: %v", err)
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

	m.allowLogger(principal).WithFields(fields).WithField("permissions", permResults).Info()
	return allowedResources, nil
}
