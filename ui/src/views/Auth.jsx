import React from 'react';
import {Banner} from '@primer/react';
import {InfoIcon, LockIcon} from '@primer/octicons-react';

// The authentication / JWT claim-mapping view. The claim mapping (F-14) is
// DEPLOYMENT config (env/config file), so it is READ-ONLY here — shown for
// transparency; changing it is a deployment concern. The API exposes it via
// GET /api/system/info (the auth.roles segment: one entry per configured
// OIDC provider).

// The API marshals protobuf messages with encoding/json, so proto fields
// arrive in their Go struct form (PascalCase); read either casing.
function field(object, ...names) {
  for (const name of names) {
    if (object && object[name] !== undefined && object[name] !== null) return object[name];
  }
  return undefined;
}

function Auth({systemInfo}) {
  const auth = systemInfo ? field(systemInfo, 'auth', 'Auth') : null;
  // auth.roles is one entry per configured OIDC provider (deployment config).
  const providerRoles = auth ? field(auth, 'roles', 'Roles') : null;
  const providers = Array.isArray(providerRoles) ? providerRoles : [];

  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">ADMIN / AUTHENTICATION</div>
          <h1>Authentication</h1>
          <p className="subtitle">How principals are identified and how token claims map to roles.</p>
        </div>
      </div>

      <Banner variant="info" title="Deployment configuration">
        The JWT claim mapping is deployment configuration (environment / config file), so it is read-only here. Change it by updating the API's configuration and restarting.
      </Banner>

      <div className="section-heading"><h2>JWT claim mapping</h2></div>
      <section className="pipeline-list" aria-live="polite">
        {!systemInfo && <div className="message">Loading authentication configuration...</div>}
        {systemInfo && providers.length === 0 && (
          <div className="auth-row">
            <span className="pipeline-icon"><LockIcon size={16} /></span>
            <div className="auth-main">
              <strong>No OIDC providers configured</strong>
              <div className="source-meta">
                <span className="source-credential">Configure auth.providers in the API's config file to enable OIDC authentication.</span>
              </div>
            </div>
          </div>
        )}
        {systemInfo && providers.map((provider) => {
          const name = field(provider, 'name', 'Name') || 'unnamed';
          const roleClaim = field(provider, 'role_claim', 'RoleClaim', 'roleClaim') || '';
          const roleMappings = field(provider, 'role_mappings', 'RoleMappings', 'roleMappings') || {};
          const roleClaimAsNames = Boolean(field(provider, 'role_claim_as_names', 'RoleClaimAsNames', 'roleClaimAsNames'));
          const mappingEntries = Object.entries(roleMappings);
          return (
            <div key={name}>
              <div className="auth-row">
                <span className="pipeline-icon"><LockIcon size={16} /></span>
                <div className="auth-main">
                  <strong>OIDC provider: <code>{name}</code></strong>
                  <div className="source-meta">
                    {roleClaim
                      ? <span className="source-credential">The token claim read for role mapping: <code>{roleClaim}</code></span>
                      : <span className="source-credential">Claim mapping disabled — only the token's roles claim and stored bindings drive roles.</span>}
                  </div>
                </div>
              </div>
              <div className="auth-row">
                <span className="pipeline-icon"><InfoIcon size={16} /></span>
                <div className="auth-main">
                  <strong>Treat claim values as role names</strong>
                  <div className="source-meta">
                    <span className="source-credential">
                      {roleClaimAsNames
                        ? 'Enabled — each value of the role claim is treated as a role name directly (in addition to any mappings below).'
                        : 'Disabled — only the mappings below grant roles; unmapped claim values are ignored.'}
                    </span>
                  </div>
                </div>
              </div>
              <div className="auth-row">
                <span className="pipeline-icon"><InfoIcon size={16} /></span>
                <div className="auth-main">
                  <strong>Claim → role mappings</strong>
                  <div className="source-meta">
                    {mappingEntries.length === 0
                      ? <span className="source-credential">No mappings configured.</span>
                      : (
                        <span className="mapping-list">
                          {mappingEntries.map(([claimValue, mappedRole]) => (
                            <span className="mapping-chip" key={claimValue}>
                              <code>{claimValue}</code> → <code>{mappedRole}</code>
                            </span>
                          ))}
                        </span>
                      )}
                  </div>
                </div>
              </div>
            </div>
          );
        })}
      </section>
    </>
  );
}

export default Auth;