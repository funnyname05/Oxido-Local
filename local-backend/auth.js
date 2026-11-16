const { createRemoteJWKSet, jwtVerify } = require('jose');

const tenantId = process.env.AZURE_TENANT_ID || process.env.VITE_AZURE_TENANT_ID;
const audience = process.env.AZURE_API_AUDIENCE || process.env.VITE_AZURE_CLIENT_ID; // clientId
const issuerV2 = tenantId ? `https://login.microsoftonline.com/${tenantId}/v2.0` : null;
const issuerV1 = tenantId ? `https://sts.windows.net/${tenantId}/` : null;
const jwks = tenantId ? createRemoteJWKSet(new URL(`https://login.microsoftonline.com/${tenantId}/discovery/v2.0/keys`)) : null;

function getRoles(claims) {
  const r = claims?.roles;
  if (Array.isArray(r)) return r;
  if (typeof r === 'string') {
    return r.replace(/^\[|\]$/g, '').split(/[\,\s]+/).filter(Boolean);
  }
  return [];
}

async function authMiddleware(req, res, next) {
  const auth = req.headers.authorization || '';
  const token = auth.startsWith('Bearer ') ? auth.slice(7) : null;
  if (!token) return res.status(401).json({ error: 'Falta token de autorización' });
  if (!jwks || !tenantId) return res.status(500).json({ error: 'Auth no configurada (falta AZURE_TENANT_ID)' });
  try {
    // Accept both api://clientId and clientId as audience for flexibility, and v1/v2 issuers
    const audiences = audience ? [audience, `api://${audience}`] : undefined;
    let payload;
    let lastErr;
    for (const iss of [issuerV2, issuerV1].filter(Boolean)) {
      try {
        ({ payload } = await jwtVerify(token, jwks, { issuer: iss, audience: audiences }));
        lastErr = null; break;
      } catch (e) { lastErr = e; }
    }
    if (lastErr) throw lastErr;
    req.claims = payload;
    req.roles = getRoles(payload);
    req.user = {
      id: payload.oid || payload.sub,
      name: payload.name,
      email: payload.preferred_username || payload.upn || payload.email,
      roles: req.roles,
    };
    next();
  } catch (err) {
    console.error('JWT error:', err.message);
    return res.status(401).json({ error: 'Token inválido o expirado' });
  }
}

function optionalAuth(req, res, next) {
  const auth = req.headers.authorization || '';
  if (!auth.startsWith('Bearer ')) return next();
  return authMiddleware(req, res, next);
}

module.exports = { authMiddleware, optionalAuth, getRoles };
