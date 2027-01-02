import React, {useState} from 'react';
import {Banner, UnderlineNav} from '@primer/react';
import {InfoIcon, KeyIcon, LockIcon} from '@primer/octicons-react';
import ScimKeys from './ScimKeys';
import ScimKeyDetail from './ScimKeyDetail';
import ScimMappings from './ScimMappings';

// The authentication view: the OIDC providers' sign-in-page presentation
// metadata (display name, description, icon, visibility, auto-login) and the
// JWT claim mapping (F-14). Both are DEPLOYMENT config (env/config file), so
// they are READ-ONLY here — shown for transparency; changing them is a
// deployment concern. The API exposes them via GET /api/system/info (the
// auth.providers and auth.roles segments: one entry per configured OIDC
// provider).

// The API marshals protobuf messages with encoding/json, so proto fields
// arrive in their Go struct form (PascalCase); read either casing.
function field(object, ...names) {
  for (const name of names) {
    if (object && object[name] !== undefined && object[name] !== null) return object[name];
  }
  return undefined;
}

function Auth({systemInfo, route}) {
  const [activeTab, setActiveTab] = useState('providers');
  // Bump after a mapping save so the key list re-resolves attachment NAMES
  // (the key stores the mapping id; a rename must show through immediately).
  const [mappingRevision, setMappingRevision] = useState(0);
  const auth = systemInfo ? field(systemInfo, 'auth', 'Auth') : null;
  // auth.providers / auth.roles are one entry per configured OIDC provider
  // (deployment config), joined by provider name.
  const providerMeta = auth ? field(auth, 'providers', 'Providers') : null;
  const providerRoles = auth ? field(auth, 'roles', 'Roles') : null;
  const providers = Array.isArray(providerMeta) ? providerMeta : [];
  const rolesByName = new Map(
    (Array.isArray(providerRoles) ? providerRoles : []).map(entry => [field(entry, 'name', 'Name') || 'unnamed', entry]),
  );

  if (route?.view === 'scim-detail' && route.id) {
    return <ScimKeyDetail id={route.id} />;
  }
  // /auth/scim deep-links straight to the SCIM tab; manual tab switches
  // stay local state.
  const tab = route?.view === 'scim' ? 'scim' : activeTab;
  return (
    <>
      <div className="page-heading">
        <div>
          <div className="eyebrow">ADMIN / AUTHENTICATION</div>
          <h1>Authentication</h1>
          <p className="subtitle">How principals are identified and how token claims map to roles.</p>
        </div>
      </div>

      <UnderlineNav aria-label="Authentication views">
        <UnderlineNav.Item
          as="button"
          aria-current={tab === 'providers' ? 'page' : undefined}
          onClick={() => setActiveTab('providers')}
        >
          Providers
        </UnderlineNav.Item>
        <UnderlineNav.Item
          as="button"
          aria-current={tab === 'scim' ? 'page' : undefined}
          onClick={() => setActiveTab('scim')}
        >
          SCIM
        </UnderlineNav.Item>
      </UnderlineNav>
      {tab === 'scim' ? (
        <div className="auth-tab-content">
          <ScimKeys mappingRevision={mappingRevision} />
          <ScimMappings onChanged={() => setMappingRevision(value => value + 1)} />
        </div>
      ) : (
      <div className="auth-tab-content">
      <Banner variant="info" title="Deployment configuration">
        Provider presentation and JWT claim mapping are deployment configuration (environment / config file), so they are read-only here. Change them by updating the API's configuration and restarting.
      </Banner>

      <div className="section-heading"><h2>OIDC providers</h2></div>
      <section className="pipeline-list" aria-live="polite">
        {!systemInfo && <div className="message">Loading authentication configuration...</div>}
        {systemInfo && providers.length === 0 && (
          <div className="auth-row">
            <span className="pipeline-icon"><LockIcon size={16} /></span>
            <div className="auth-main">
              <strong>No OIDC providers configured</strong>
              <div className="source-meta">
                <span className="source-credential">Configure auth.idp in the API's config file to enable OIDC authentication.</span>
              </div>
            </div>
          </div>
        )}
        {systemInfo && providers.map((provider) => {
          const name = field(provider, 'name', 'Name') || 'unnamed';
          const displayName = field(provider, 'display_name', 'DisplayName', 'displayName') || name;
          const description = field(provider, 'description', 'Description') || '';
          const icon = field(provider, 'icon', 'Icon') || '';
          const showInUI = field(provider, 'show_in_ui', 'ShowInUI', 'showInUI') !== false;
          const autoLogin = Boolean(field(provider, 'auto_login', 'AutoLogin', 'autoLogin'));
          return (
            <div key={name}>
              <div className="auth-row">
                <span className="pipeline-icon"><KeyIcon size={16} /></span>
                <div className="auth-main">
                  <strong>OIDC provider: <code>{name}</code></strong>
                  <div className="source-meta">
                    <span className="source-credential">Sign-in display name: <code>{displayName}</code></span>
                    {description && <span className="source-credential">Description: {description}</span>}
                    {icon && <span className="source-credential">Icon: <code>{icon}</code></span>}
                    {!showInUI && <span className="source-credential">Hidden from the sign-in page (tokens still authenticate).</span>}
                    {autoLogin && <span className="source-credential">Auto-login: the sign-in page redirects straight here.</span>}
                  </div>
                </div>
              </div>
            </div>
          );
        })}
      </section>

      <div className="section-heading"><h2>JWT claim mapping</h2></div>
      <section className="pipeline-list" aria-live="polite">
        {!systemInfo && <div className="message">Loading authentication configuration...</div>}
        {systemInfo && providers.length === 0 && (
          <div className="auth-row">
            <span className="pipeline-icon"><LockIcon size={16} /></span>
            <div className="auth-main">
              <strong>No OIDC providers configured</strong>
              <div className="source-meta">
                <span className="source-credential">Configure auth.idp in the API's config file to enable OIDC authentication.</span>
              </div>
            </div>
          </div>
        )}
        {systemInfo && providers.map((provider) => {
          const name = field(provider, 'name', 'Name') || 'unnamed';
          const rolesEntry = rolesByName.get(name) || {};
          const roleClaim = field(rolesEntry, 'role_claim', 'RoleClaim', 'roleClaim') || '';
          const roleMappings = field(rolesEntry, 'role_mappings', 'RoleMappings', 'roleMappings') || {};
          const roleClaimAsNames = Boolean(field(rolesEntry, 'role_claim_as_names', 'RoleClaimAsNames', 'roleClaimAsNames'));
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
      </div>
      )}
    </>
  );
}

export default Auth;