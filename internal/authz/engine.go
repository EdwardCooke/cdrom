package authz

import (
	"context"
	"sync"
)

// Role is a role's definition as read from the role catalog. It is the
// engine's local form of a role (decoupled from the wire/DB types): its name,
// description, built-in flag, the permissions it grants directly, the roles
// it includes (composition), and its pipeline scope. An empty PipelineIDs
// set means the role applies platform-wide (unscoped); a non-empty set
// restricts the role's resource-scoped permissions to those pipelines.
type Role struct {
	Name        string
	Description string
	BuiltIn     bool
	Permissions []string
	Includes    []string
	PipelineIDs []int64
}

// Binding is a stored role binding as read from the catalog: a role attached
// to a principal. The binding carries no scope of its own — the role's
// PipelineIDs decide it.
type Binding struct {
	PrincipalKind string
	PrincipalID   string
	RoleName      string
}

// RoleSource is how the engine reads the role catalog (roles and bindings).
// The API implements it over the Database service (which owns the rows), so
// every API replica sees the same catalog. The engine caches the catalog
// locally and invalidates it on role/binding change events (F-23).
type RoleSource interface {
	// ListRoles returns every role (built-in and custom).
	ListRoles(ctx context.Context) ([]Role, error)
	// ListBindings returns every stored role binding.
	ListBindings(ctx context.Context) ([]Binding, error)
}

// Principal is the identity being authorized: its kind (user or
// service-account), its identifier (a user's id / the token's subject, or a
// service account's id), and the roles stamped onto its token's roles claim
// (the fast path for users known to the built-in IdP).
type Principal struct {
	Kind       string
	ID         string
	TokenRoles []string
}

// Resource is the resource an action targets. PipelineID of 0 means the
// action is not pipeline-scoped (a platform-wide action, e.g. creating a
// pipeline or managing roles).
type Resource struct {
	PipelineID int64
}

// PermissionSet is a principal's effective permissions, split by scope: the
// permissions granted platform-wide (by the principal's unscoped roles) and,
// per pipeline, the resource-scoped permissions granted for that pipeline (by
// the principal's pipeline-scoped roles).
type PermissionSet struct {
	// PlatformWide is the set of permissions granted platform-wide.
	PlatformWide map[string]bool
	// Scoped is, per pipeline id, the set of resource-scoped permissions
	// granted for that pipeline.
	Scoped map[int64]map[string]bool
}

// roleGrant records how a role applies to a principal: whether it is
// unscoped (platform-wide) and which pipelines it is scoped to. The scope
// comes from the role definition, not from the grant.
type roleGrant struct {
	unscoped  bool
	pipelines map[int64]bool
}

// catalog is the engine's cached view of the role catalog: the roles (by
// name), each role's effective (expanded) permission set, and all stored
// bindings. It is immutable once built; the engine replaces it wholesale on
// invalidation.
type catalog struct {
	roles     map[string]Role
	rolePerms map[string]map[string]bool
	bindings  []Binding
}

// Engine is the authorization engine. It is stateless except for a short-lived
// cache of the role catalog, which it invalidates on role/binding change
// events (F-23) so a grant takes effect on every API replica without a
// restart.
type Engine struct {
	source RoleSource
	mu     sync.Mutex
	cat    *catalog
}

// New creates an authorization engine that reads its role catalog from
// source.
func New(source RoleSource) *Engine {
	return &Engine{source: source}
}

// Invalidate drops the cached role catalog so the next check re-fetches it.
// The API calls it when a role/binding change event arrives on the shared
// event log (F-23), so a role or binding change takes effect on this replica
// within the tail cadence.
func (e *Engine) Invalidate() {
	e.mu.Lock()
	e.cat = nil
	e.mu.Unlock()
}

// catalogLocked returns the cached catalog, fetching and building it if
// absent. The caller must hold e.mu.
func (e *Engine) catalogLocked(ctx context.Context) (*catalog, error) {
	if e.cat != nil {
		return e.cat, nil
	}
	roles, err := e.source.ListRoles(ctx)
	if err != nil {
		return nil, err
	}
	bindings, err := e.source.ListBindings(ctx)
	if err != nil {
		return nil, err
	}
	byName := make(map[string]Role, len(roles))
	for _, r := range roles {
		byName[r.Name] = r
	}
	cat := &catalog{
		roles:     byName,
		rolePerms: make(map[string]map[string]bool, len(roles)),
		bindings:  bindings,
	}
	for name := range byName {
		cat.rolePerms[name] = expandRole(byName, name, map[string]bool{})
	}
	e.cat = cat
	return cat, nil
}

// expandRole returns the effective permission set of the named role: the
// union of the role's own permissions and the effective permissions of every
// role it includes (expanded transitively). visiting guards against include
// cycles (a role that includes itself, directly or indirectly).
func expandRole(roles map[string]Role, name string, visiting map[string]bool) map[string]bool {
	perms := map[string]bool{}
	r, ok := roles[name]
	if !ok {
		return perms // an unknown role contributes no permissions
	}
	if visiting[name] {
		return perms // cycle: stop expanding
	}
	visiting[name] = true
	for _, p := range r.Permissions {
		perms[p] = true
	}
	for _, inc := range r.Includes {
		for p := range expandRole(roles, inc, visiting) {
			perms[p] = true
		}
	}
	return perms
}

// principalGrants returns, for each role that applies to the principal, how
// that role is granted to it: unscoped (platform-wide) and/or scoped to
// specific pipelines. A role applies via the principal's token roles and/or
// its stored bindings; the GRANT's scope comes from the role definition
// itself (cat.roles), so a token-stamped role and a bound role behave
// identically.
func principalGrants(cat *catalog, p Principal) map[string]*roleGrant {
	grants := map[string]*roleGrant{}
	grant := func(name string) *roleGrant {
		g, ok := grants[name]
		if !ok {
			g = &roleGrant{pipelines: map[int64]bool{}}
			grants[name] = g
		}
		return g
	}
	for _, r := range p.TokenRoles {
		grant(r)
	}
	for _, b := range cat.bindings {
		if b.PrincipalKind != p.Kind || b.PrincipalID != p.ID {
			continue
		}
		grant(b.RoleName)
	}
	// Stamp each granted role's scope from the catalog definition.
	for name, g := range grants {
		if role, ok := cat.roles[name]; ok {
			if len(role.PipelineIDs) == 0 {
				g.unscoped = true
			} else {
				for _, pid := range role.PipelineIDs {
					if pid != 0 {
						g.pipelines[pid] = true
					}
				}
			}
		}
	}
	return grants
}

// Check reports whether the principal may perform the named permission on the
// resource. It is deny-by-default: a principal is allowed only if one of its
// roles grants the permission with a scope that covers the resource. A
// resource-scoped permission is satisfied by an unscoped grant of the role or
// a scoped grant on the resource's pipeline; a platform-wide permission is
// satisfied only by an unscoped grant.
func (e *Engine) Check(ctx context.Context, p Principal, permission string, res Resource) (bool, error) {
	e.mu.Lock()
	cat, err := e.catalogLocked(ctx)
	if err != nil {
		e.mu.Unlock()
		return false, err
	}
	ok := checkLocked(cat, p, permission, res)
	e.mu.Unlock()
	return ok, nil
}

func checkLocked(cat *catalog, p Principal, permission string, res Resource) bool {
	grants := principalGrants(cat, p)
	for roleName, g := range grants {
		perms, ok := cat.rolePerms[roleName]
		if !ok || !perms[permission] {
			continue
		}
		if isResourceScoped(permission) {
			// A resource-scoped permission is satisfied by an unscoped role,
			// or a role scoped to the resource's pipeline.
			if g.unscoped || (res.PipelineID != 0 && g.pipelines[res.PipelineID]) {
				return true
			}
		} else {
			// A platform-wide permission is satisfied only by an unscoped
			// role (a scoped role never grants platform-wide power).
			if g.unscoped {
				return true
			}
		}
	}
	return false
}

// VisiblePipelines reports which pipelines the principal may VIEW
// (pipelines.can-view), as a tri-state:
//
//   - unrestricted (true, nil): an unscoped grant covers every pipeline, so
//     the caller sees the whole population.
//   - restricted (false, ids): only the listed pipeline ids are visible
//     (possibly none — a principal with no view grant sees nothing).
//
// Collection endpoints (the pipelines list, the overview board) use it to
// FILTER instead of gating on Resource{}: a scoped grant satisfies
// Check(..., Resource{PipelineID: id}) for its pipelines but never the
// id-less form, so a bare gate would hide every pipeline from a scoped
// user. Per-pipeline endpoints keep using Check with the concrete id.
func (e *Engine) VisiblePipelines(ctx context.Context, p Principal) (unrestricted bool, ids []int64, err error) {
	e.mu.Lock()
	cat, err := e.catalogLocked(ctx)
	if err != nil {
		e.mu.Unlock()
		return false, nil, err
	}
	ok, ids := visiblePipelinesLocked(cat, p)
	e.mu.Unlock()
	return ok, ids, nil
}

func visiblePipelinesLocked(cat *catalog, p Principal) (bool, []int64) {
	seen := map[int64]bool{}
	// Non-nil from the start: a restricted principal with NO view grants
	// must return an empty (non-nil) slice — nil is the unrestricted
	// sentinel, so conflating them would show every pipeline.
	ids := []int64{}
	for roleName, g := range principalGrants(cat, p) {
		if !cat.rolePerms[roleName][PermPipelinesView] {
			continue
		}
		if g.unscoped {
			return true, nil
		}
		for pid := range g.pipelines {
			if pid != 0 && !seen[pid] {
				seen[pid] = true
				ids = append(ids, pid)
			}
		}
	}
	return false, ids
}

// PermissionsFor returns the principal's effective permissions, split by
// scope: the permissions granted platform-wide (by its unscoped roles) and,
// per pipeline, the resource-scoped permissions granted for that pipeline (by
// its pipeline-scoped roles).
func (e *Engine) PermissionsFor(ctx context.Context, p Principal) (*PermissionSet, error) {
	e.mu.Lock()
	cat, err := e.catalogLocked(ctx)
	if err != nil {
		e.mu.Unlock()
		return nil, err
	}
	set := &PermissionSet{
		PlatformWide: map[string]bool{},
		Scoped:       map[int64]map[string]bool{},
	}
	for roleName, g := range principalGrants(cat, p) {
		perms, ok := cat.rolePerms[roleName]
		if !ok {
			continue
		}
		for perm := range perms {
			if g.unscoped {
				set.PlatformWide[perm] = true
			}
			for pid := range g.pipelines {
				if !isResourceScoped(perm) {
					continue
				}
				if set.Scoped[pid] == nil {
					set.Scoped[pid] = map[string]bool{}
				}
				set.Scoped[pid][perm] = true
			}
		}
	}
	e.mu.Unlock()
	return set, nil
}

// CanGrant reports whether the caller may bind the named role to a target
// principal. Granting a role is itself a permission (roles.can-assign), and
// it is bounded: the caller may bind a role only if the caller already holds
// that role. Since scope lives on the role, holding it suffices — the grant
// inherits the role's scope. This is what keeps an operator from promoting
// someone to admin; the admin role is grantable only by a principal that
// holds it.
func (e *Engine) CanGrant(ctx context.Context, caller Principal, roleName string) (bool, error) {
	return e.CanGrantWithPermission(ctx, caller, roleName, PermRolesAssign)
}

// CanGrantWithPermission is CanGrant with an explicit grant permission: it
// reports whether the caller may bind the named role to a target principal,
// where the caller must hold grantPermission (a platform-wide permission) and
// the role being granted. The API uses it for service-account role
// assignment (F-26), which is gated by service-accounts.can-assign-roles
// rather than roles.can-assign.
func (e *Engine) CanGrantWithPermission(ctx context.Context, caller Principal, roleName string, grantPermission string) (bool, error) {
	e.mu.Lock()
	cat, err := e.catalogLocked(ctx)
	if err != nil {
		e.mu.Unlock()
		return false, err
	}
	ok := canGrantWithPermissionLocked(cat, caller, roleName, grantPermission)
	e.mu.Unlock()
	return ok, nil
}

func canGrantLocked(cat *catalog, caller Principal, roleName string) bool {
	return canGrantWithPermissionLocked(cat, caller, roleName, PermRolesAssign)
}

// canGrantWithPermissionLocked is canGrantLocked with an explicit grant
// permission: the caller must hold grantPermission (a platform-wide
// permission, so it must be granted unscoped) and the role being granted.
// Only the caller's directly-held roles (token roles and stored bindings)
// count — not roles reached by composition — so a principal cannot delegate
// a role it merely inherits.
func canGrantWithPermissionLocked(cat *catalog, caller Principal, roleName string, grantPermission string) bool {
	// The caller must hold the grant permission (a platform-wide permission,
	// so it must be granted unscoped).
	if !checkLocked(cat, caller, grantPermission, Resource{}) {
		return false
	}
	// The caller must hold the role being granted.
	_, ok := principalGrants(cat, caller)[roleName]
	return ok
}
