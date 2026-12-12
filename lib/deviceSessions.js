const { createHash, randomUUID } = require('node:crypto');

const IDLE_INTERVAL = "INTERVAL '10 minutes'";
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const isSessionId = (id) => typeof id === 'string' && UUID.test(id);

function problem(message, statusCode, code) {
  return Object.assign(new Error(message), { statusCode, code });
}

function describeClient(userAgent, isPwa) {
  const ua = String(userAgent || '').slice(0, 512);
  const deviceType = /iPad|Tablet|Android(?!.*Mobile)|Macintosh.*Mobile/i.test(ua) ? 'tablet'
    : /Mobile|iPhone|iPod/i.test(ua) ? 'mobile' : ua ? 'desktop' : 'unknown';
  const browser = /Edg(?:A|iOS)?\//.test(ua) ? 'Edge' : /OPR\/|Opera/.test(ua) ? 'Opera'
    : /Firefox\/|FxiOS\//.test(ua) ? 'Firefox' : /Chrome\/|CriOS\//.test(ua) ? 'Chrome'
    : /Safari\//.test(ua) ? 'Safari' : 'Unbekannt';
  return { deviceType, browser, isPwa: isPwa === true };
}

function sessionStatus(row, now) {
  if (row.ended_at) return row.end_reason;
  if (Number(new Date(row.expires_at)) <= now) return 'expired';
  if (row.idle_expires_at && Number(new Date(row.idle_expires_at)) <= now) return 'idle';
  return 'active';
}

function sessionView(row, now = Date.now()) {
  return {
    id: row.id, deviceId: row.device_id, revision: row.revision,
    signedInAt: new Date(row.signed_in_at), lastActivityAt: new Date(row.last_activity_at),
    idleExpiresAt: row.idle_expires_at == null ? null : new Date(row.idle_expires_at),
    expiresAt: new Date(row.expires_at), serverTime: new Date(now),
    autoLogoutEnabled: row.idle_expires_at != null, deviceType: row.device_type, browser: row.browser, isPwa: row.is_pwa,
  };
}

function assertSession(row, now = Date.now()) {
  if (!row) throw problem('Sitzung ungültig. Bitte erneut anmelden.', 401, 'SESSION_INVALID');
  const status = sessionStatus(row, now);
  if (status === 'idle') throw problem('Du wurdest wegen Inaktivität abgemeldet.', 401, 'SESSION_IDLE');
  if (status === 'expired') throw problem('Deine Sitzung ist abgelaufen. Bitte erneut anmelden.', 401, 'SESSION_EXPIRED');
  if (status !== 'active') throw problem('Diese Gerätesitzung wurde beendet. Bitte erneut anmelden.', 401, 'SESSION_REVOKED');
}

async function transaction(pool, work) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await work(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally { client.release(); }
}

function createDeviceSessions(pool) {
  const read = async (id, user, client = pool) => {
    if (!isSessionId(id)) return null;
    const { rows } = await client.query(`SELECT * FROM core.auth_device_sessions
      WHERE id=$1 AND user_id=$2 AND token_version=$3 AND session_epoch=$4${client === pool ? '' : ' FOR SHARE'}`,
    [id, user.id, user.token_version, user.session_epoch]);
    return rows[0] || null;
  };

  return {
    open(user, request, lifetimeSeconds) {
      const key = request.body?.installationKey;
      const digest = createHash('sha256').update(typeof key === 'string' && UUID.test(key) ? key.toLowerCase() : randomUUID()).digest('hex');
      const { deviceType, browser, isPwa } = describeClient(request.get?.('user-agent'), request.body?.isPwa);
      return transaction(pool, async (client) => {
        const { rows: [device] } = await client.query(`INSERT INTO core.auth_devices (installation_digest) VALUES ($1)
          ON CONFLICT (installation_digest) DO UPDATE SET installation_digest=EXCLUDED.installation_digest
          RETURNING id,auto_logout_enabled`, [digest]);
        const { rows: [session] } = await client.query(`WITH observed AS (SELECT clock_timestamp() AS ts)
          INSERT INTO core.auth_device_sessions
            (device_id,user_id,token_version,session_epoch,device_type,browser,is_pwa,signed_in_at,last_activity_at,idle_expires_at,expires_at)
          SELECT $1,$2,$3,$4,$5,$6,$7,ts,ts,CASE WHEN $8 THEN ts+ ${IDLE_INTERVAL} END,ts+($9::int * INTERVAL '1 second')
          FROM observed RETURNING *`,
        [device.id, user.id, user.token_version, user.session_epoch, deviceType, browser, isPwa, device.auto_logout_enabled, lifetimeSeconds]);
        return session;
      });
    },
    read,
    async touch(id, user) {
      const { rows: [updated] } = await pool.query(`UPDATE core.auth_device_sessions
        SET revision=revision+1, last_activity_at=clock_timestamp(),
          idle_expires_at=CASE WHEN idle_expires_at IS NOT NULL THEN clock_timestamp()+ ${IDLE_INTERVAL} END
        WHERE id=$1 AND user_id=$2 AND token_version=$3 AND session_epoch=$4
          AND ended_at IS NULL AND expires_at>clock_timestamp()
          AND (idle_expires_at IS NULL OR idle_expires_at>clock_timestamp())
        RETURNING *`, [id, user.id, user.token_version, user.session_epoch]);
      if (updated) return updated;
      assertSession(await read(id, user));
      throw problem('Sitzung ungültig. Bitte erneut anmelden.', 401, 'SESSION_INVALID');
    },
    async rotate(client, id, user, newTokenVersion, lifetimeSeconds) {
      const { rows: [updated] } = await client.query(`UPDATE core.auth_device_sessions
        SET revision=revision+1, token_version=$5, expires_at=clock_timestamp()+($6::int * INTERVAL '1 second')
        WHERE id=$1 AND user_id=$2 AND token_version=$3 AND session_epoch=$4
          AND ended_at IS NULL AND expires_at>clock_timestamp()
          AND (idle_expires_at IS NULL OR idle_expires_at>clock_timestamp())
        RETURNING *`, [id, user.id, user.token_version, user.session_epoch, newTokenVersion, lifetimeSeconds]);
      if (!updated) throw problem('Sitzung ungültig. Bitte erneut anmelden.', 401, 'SESSION_INVALID');
      return updated;
    },
    async end(id, user, reason = 'logout') {
      if (typeof id !== 'string' || !UUID.test(id)) throw problem('Ungültige Sitzungs-ID.', 400);
      const { rowCount } = await pool.query(`UPDATE core.auth_device_sessions
        SET ended_at=clock_timestamp(),end_reason=$2
        WHERE id=$1 AND ($3::integer IS NULL OR user_id=$3) AND ended_at IS NULL
          AND expires_at>clock_timestamp() AND (idle_expires_at IS NULL OR idle_expires_at>clock_timestamp())`,
      [id, reason, user?.id || null]);
      return rowCount > 0;
    },
    async list() {
      const { rows } = await pool.query(`SELECT s.*, d.name AS device_name, d.auto_logout_enabled, u.name AS user_name,
        u.filiale, (u.active AND u.token_version=s.token_version AND c.session_epoch=s.session_epoch) AS authorized
        FROM core.auth_device_sessions s JOIN core.auth_devices d ON d.id=s.device_id
        JOIN public.users u ON u.id=s.user_id CROSS JOIN core.app_runtime_control c
        WHERE c.control_key='global' ORDER BY s.signed_in_at DESC, s.id DESC`);
      const now = Date.now();
      return rows.map(row => {
        const status = sessionStatus(row, now);
        return {
          ...sessionView(row, now), deviceName: row.device_name, userId: row.user_id, userName: row.user_name,
          filiale: row.filiale, autoLogoutEnabled: row.auto_logout_enabled,
          status: status === 'active' && !row.authorized ? 'revoked' : status,
        };
      });
    },
    configure(id, input) {
      if (typeof id !== 'string' || !UUID.test(id)) throw problem('Ungültige Geräte-ID.', 400);
      const name = input?.name;
      const autoLogout = input?.autoLogoutEnabled;
      if ((name !== undefined && (typeof name !== 'string' || name.trim().length > 80))
          || (autoLogout !== undefined && typeof autoLogout !== 'boolean')
          || (name === undefined && autoLogout === undefined)) throw problem('Ungültige Geräteeinstellungen.', 400);
      return transaction(pool, async (client) => {
        const { rows: [device] } = await client.query('SELECT * FROM core.auth_devices WHERE id=$1 FOR UPDATE', [id]);
        if (!device) throw problem('Gerät wurde nicht gefunden.', 404);
        await client.query(`UPDATE core.auth_devices SET name=$2, auto_logout_enabled=$3 WHERE id=$1`,
        [id, name === undefined ? device.name : name.trim() || null, autoLogout ?? device.auto_logout_enabled]);
        if (autoLogout !== undefined && autoLogout !== device.auto_logout_enabled) {
          await client.query(`SELECT id FROM core.auth_device_sessions
            WHERE device_id=$1 AND ended_at IS NULL AND expires_at>clock_timestamp() FOR UPDATE`, [id]);
          await client.query(`UPDATE core.auth_device_sessions
            SET revision=revision+1, ended_at=CASE WHEN idle_expires_at<=statement_timestamp()
                    OR ($2 AND last_activity_at+ ${IDLE_INTERVAL}<=statement_timestamp()) THEN statement_timestamp() END,
                end_reason=CASE WHEN idle_expires_at<=statement_timestamp()
                    OR ($2 AND last_activity_at+ ${IDLE_INTERVAL}<=statement_timestamp()) THEN 'idle' END,
                idle_expires_at=CASE WHEN $2 THEN last_activity_at+ ${IDLE_INTERVAL} END
            WHERE device_id=$1 AND ended_at IS NULL AND expires_at>statement_timestamp()`, [id, autoLogout]);
        }
      });
    },
  };
}

module.exports = { assertSession, createDeviceSessions, describeClient, isSessionId, sessionStatus, sessionView };
