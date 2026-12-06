const CHANNEL = 'alex_module_2_changed';

function singleLine(value) {
  return String(value || '{}').replace(/[\r\n]+/g, ' ');
}

async function streamAlexModule2Changes({ pool, req, res, heartbeatMs = 20000 }) {
  let client;
  let heartbeat;
  let closed = false;
  let streaming = false;
  function notify(notification) {
    if (streaming && !closed && notification.channel === CHANNEL) {
      res.write(`event: change\ndata: ${singleLine(notification.payload)}\n\n`);
    }
  }
  const cleanup = async () => {
    if (closed) return;
    closed = true;
    if (heartbeat) clearInterval(heartbeat);
    if (client) {
      client.removeListener('notification', notify);
      let releaseError;
      try {
        await client.query(`UNLISTEN ${CHANNEL}`);
      } catch (error) {
        releaseError = error;
      }
      client.removeListener('error', cleanup);
      client.release(releaseError);
    }
    if (streaming && !res.writableEnded) res.end();
  };
  req.once('aborted', cleanup);
  res.once('close', cleanup);
  try {
    client = await pool.connect();
    if (closed) {
      client.release();
      return;
    }
    client.on('notification', notify);
    client.on('error', cleanup);
    await client.query(`LISTEN ${CHANNEL}`);
    if (closed) return;
    res.status(200);
    res.set({
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'private, no-store, no-transform',
      Connection: 'keep-alive',
      'X-Accel-Buffering': 'no',
    });
    streaming = true;
    res.flushHeaders?.();
    res.write('retry: 3000\nevent: ready\ndata: {"connected":true}\n\n');
    heartbeat = setInterval(() => {
      if (!closed) res.write(`: heartbeat ${Date.now()}\n\n`);
    }, heartbeatMs);
    heartbeat.unref?.();
  } catch (error) {
    await cleanup();
    throw error;
  }
}

module.exports = { CHANNEL, streamAlexModule2Changes };
