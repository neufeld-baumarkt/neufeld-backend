const jwt = require('jsonwebtoken');
const { FORCE_MODE_ENFORCE, MAX_LEGACY_WINDOW_MS, TOKEN_MODE_DUAL_LEGACY } = require('../lib/productionAuthIntegration');
const { assertSession, isSessionId } = require('../lib/deviceSessions');

let defaultOptions = null;

function createVerifyToken(options = {}) {
  const jwtSecret = options.jwtSecret || process.env.JWT_SECRET;
  const integration = options.integration || {};
  const deviceSessions = options.deviceSessions;
  const tokenMode = integration.tokenMode || 'strict';
  const forceMode = integration.forcePasswordChangeMode || FORCE_MODE_ENFORCE;
  const now = options.now || Date.now;
  if (!jwtSecret) throw new Error('JWT_SECRET is not set in environment variables');

  return function verifyToken(requiredRoleOrOptions = null) {
    const routeOptions = typeof requiredRoleOrOptions === 'string'
      ? { requiredRole: requiredRoleOrOptions }
      : (requiredRoleOrOptions || {});
    return async (req, res, next) => {
      res.setHeader('Cache-Control', 'no-store');
      const authHeader = req.headers.authorization;
      if (!authHeader || !authHeader.startsWith('Bearer ')) {
        return res.status(401).json({ message: 'Kein Zugriffstoken gefunden. Bitte erneut anmelden.' });
      }
      try {
        const decoded = jwt.verify(authHeader.slice(7), jwtSecret, { algorithms: ['HS256'] });
        const { id, tokenVersion, sessionEpoch, sid } = decoded;
        const isVersioned = Number.isInteger(tokenVersion) && tokenVersion >= 0;
        const issuedAtMs = Number(decoded.iat) * 1000;
        const expiresAtMs = Number(decoded.exp) * 1000;
        const currentTime = now();
        const validLifetime = Number.isFinite(issuedAtMs) && Number.isFinite(expiresAtMs)
          && issuedAtMs <= currentTime + 60_000 && expiresAtMs > issuedAtMs
          && expiresAtMs - issuedAtMs <= MAX_LEGACY_WINDOW_MS;
        const legacy = tokenVersion === undefined && tokenMode === TOKEN_MODE_DUAL_LEGACY
          && validLifetime && issuedAtMs <= Number(integration.legacyAcceptUntil)
          && currentTime <= Number(integration.legacyAcceptUntil);
        if (!Number.isInteger(id) || id <= 0 || !validLifetime || (!isVersioned && !legacy)) {
          throw new Error('Invalid token claims');
        }
        const pool = options.pool || require('../db');
        if (deviceSessions && !isSessionId(sid)) assertSession(null);
        const loadCurrent = async (queryable, lock = '') => {
          const includeSession = deviceSessions && !lock;
          return (await queryable.query(`SELECT u.id,u.name,u.role,u.filiale,u.email,u.force_password_change,u.active,u.token_version,
             c.mode AS runtime_mode,c.session_epoch${includeSession ? ', to_jsonb(s) AS device_session' : ''}
           FROM public.users u CROSS JOIN core.app_runtime_control c
           ${includeSession ? `LEFT JOIN core.auth_device_sessions s ON s.id=$2 AND s.user_id=u.id
             AND s.token_version=u.token_version AND s.session_epoch=c.session_epoch` : ''}
           WHERE u.id=$1 AND c.control_key='global' LIMIT 1 ${lock}`, includeSession ? [id, sid] : [id])).rows[0];
        };
        const current = await loadCurrent(pool);
        const isInvalid = (current) => !current || current.active !== true
            || (isVersioned && Number(current.token_version) !== tokenVersion)
            || (legacy && Number(current.token_version) !== 0)
            || Number(current.session_epoch ?? 0) !== Number(sessionEpoch ?? 0);
        if (isInvalid(current)) {
          return res.status(401).json({ message: 'Sitzung ungültig. Bitte erneut anmelden.' });
        }
        req.user = {
          id: Number(current.id), name: current.name, role: current.role,
          filiale: current.filiale || null, email: current.email, active: true,
          force_password_change: current.force_password_change === true,
          token_version: Number(current.token_version),
          session_epoch: Number(current.session_epoch ?? 0),
        };
        if (deviceSessions) {
          req.deviceSession = current.device_session;
          assertSession(req.deviceSession, now());
        }
        req.authTokenKind = legacy ? 'legacy' : 'versioned';
        if (forceMode === FORCE_MODE_ENFORCE && req.user.force_password_change && routeOptions.allowForcePasswordChange !== true) {
          return res.status(403).json({ code: 'PASSWORD_CHANGE_REQUIRED', message: 'Passwortänderung erforderlich.' });
        }
        if (routeOptions.requiredRole && req.user.role !== routeOptions.requiredRole) {
          return res.status(403).json({ message: 'Zugriff verweigert.' });
        }
        if (current.runtime_mode === 'maintenance'
            && !(routeOptions.allowMaintenanceAdmin === true && req.user.role === 'Admin')) {
          return res.status(503).json({ code: 'MAINTENANCE_ACTIVE', message: 'Die Anwendung befindet sich vorübergehend im Wartungsmodus.' });
        }
        req.revalidateAuth = async (client) => {
          const current = await loadCurrent(client, 'FOR SHARE OF u, c');
          const session = deviceSessions && await deviceSessions.read(sid, req.user, client);
          const invalidSession = () => Object.assign(new Error('Sitzung abgelaufen oder ungültig. Bitte erneut anmelden.'), { statusCode: 401 });
          const assertUnexpired = () => {
            const currentTime = now();
            if (currentTime >= expiresAtMs || (legacy && currentTime > Number(integration.legacyAcceptUntil))) throw invalidSession();
            if (deviceSessions) assertSession(session, currentTime);
          };
          assertUnexpired();
          if (isInvalid(current)) {
            throw invalidSession();
          }
          if (current.role !== req.user.role || (current.filiale || null) !== req.user.filiale
              || (forceMode === FORCE_MODE_ENFORCE && current.force_password_change && !routeOptions.allowForcePasswordChange)) {
            throw Object.assign(new Error('Die Berechtigung hat sich geändert. Bitte erneut anmelden.'), { statusCode: 403 });
          }
          if (current.runtime_mode === 'maintenance'
              && !(routeOptions.allowMaintenanceAdmin === true && current.role === 'Admin')) {
            throw Object.assign(new Error('Die Anwendung befindet sich vorübergehend im Wartungsmodus.'), { statusCode: 503 });
          }
          return assertUnexpired;
        };
        return next();
      } catch (error) {
        if (error.statusCode === 401 && error.code?.startsWith('SESSION_')) {
          return res.status(401).json({ code: error.code, message: error.message });
        }
        if (error.name === 'TokenExpiredError') {
          return res.status(401).json({ message: 'Token abgelaufen. Bitte erneut anmelden.' });
        }
        return res.status(401).json({ message: 'Token ungültig.' });
      }
    };
  };
}

function verifyToken(requiredRoleOrOptions) {
  return createVerifyToken(defaultOptions || {})(requiredRoleOrOptions);
}
verifyToken.createVerifyToken = createVerifyToken;
verifyToken.configureDefault = function configureDefault(options) {
  if (!options?.pool || !options?.jwtSecret) {
    throw new TypeError('Default token verification requires pool and jwtSecret.');
  }
  defaultOptions = Object.freeze({
    pool: options.pool,
    jwtSecret: options.jwtSecret,
    integration: options.integration || {},
    deviceSessions: options.deviceSessions,
  });
};

module.exports = verifyToken;
