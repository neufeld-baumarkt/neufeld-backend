'use strict';

const { randomUUID } = require('node:crypto');

const text = (value) => typeof value === 'string' ? value.trim() : '';
const error = (message, statusCode = 400) => Object.assign(new Error(message), { statusCode });

function priceToCents(price) {
  if (!Number.isFinite(price) || price <= 0 || price > 100000 || Math.round(price * 100) / 100 !== price) {
    throw error('EK pro Stück muss positiv sein und darf höchstens zwei Nachkommastellen haben');
  }
  return Math.round(price * 100);
}

function normalizeBevermannArticle(article) {
  const name = text(article?.name);
  const supplierArticleNo = text(article?.supplier_article_no);
  const customerArticleNo = text(article?.kunden_art_nr);
  const ean = text(article?.ean);
  const ve = article?.ve_stueck;
  const price = article?.ek_einzel;
  const sortIndex = article?.sort_index ?? null;

  if (!name || name.length > 250) throw error('Artikelbezeichnung fehlt oder ist zu lang');
  if (!supplierArticleNo || supplierArticleNo.length > 100) throw error('Bevermann-Art.-Nr. fehlt oder ist zu lang');
  if (customerArticleNo.length > 100) throw error('Neufeld-Art.-Nr. ist zu lang');
  if (ean && !/^\d{8,14}$/.test(ean)) throw error('EAN muss aus 8 bis 14 Ziffern bestehen');
  if (!Number.isInteger(ve) || ve < 1 || ve > 1000000) throw error('Palettengröße muss zwischen 1 und 1.000.000 Stück liegen');
  const priceCents = priceToCents(price);
  if (sortIndex !== null && (!Number.isInteger(sortIndex) || sortIndex < 0 || sortIndex > 1000000)) {
    throw error('Sortierung muss eine ganze Zahl zwischen 0 und 1.000.000 sein');
  }

  return {
    name,
    supplier_article_no: supplierArticleNo,
    kunden_art_nr: customerArticleNo || null,
    ean: ean || null,
    ve_stueck: ve,
    ek_cent: priceCents,
    ...(article.ek_10_einzel !== undefined ? { ek_10_cent: article.ek_10_einzel === null ? null : priceToCents(article.ek_10_einzel) } : {}),
    sort_index: sortIndex,
  };
}

function bevermannArticleDto(article) {
  return {
    ...article,
    orderable: article.aktiv,
    ek_einzel: article.ek_cent / 100,
    ek_pro_karton: article.ek_cent * article.ve_stueck / 100,
    ek_10_einzel: article.ek_10_cent == null ? null : article.ek_10_cent / 100,
    ek_10_pro_karton: article.ek_10_cent == null ? null : article.ek_10_cent * article.ve_stueck / 100,
  };
}

async function listBevermannArticles(db, baseline) {
  const result = await db.query(
    `SELECT DISTINCT ON (article_id) article_id, revision, article
     FROM "order".order_bevermann_article_revisions
     ORDER BY article_id, revision DESC`
  );
  const articles = new Map(baseline.map((item, index) => [
    item.id, { ...item, aktiv: item.orderable, sort_index: (index + 1) * 10, revision: 0 },
  ]));
  for (const row of result.rows) {
    articles.set(row.article_id, { ...row.article, id: row.article_id, revision: row.revision });
  }
  return [...articles.values()].sort((a, b) => a.sort_index - b.sort_index || a.name.localeCompare(b.name, 'de') || a.id.localeCompare(b.id));
}

async function saveBevermannArticle({ db, baseline, id, revision, article, active, user }) {
  const updatedFields = active === undefined ? normalizeBevermannArticle(article) : null;
  if (id && (!Number.isInteger(revision) || revision < 0)) throw error('Artikelversion fehlt oder ist ungültig');
  const client = await db.connect();
  try {
    await client.query('BEGIN');
    await client.query("SELECT pg_advisory_xact_lock(hashtext('order.bevermann_article_master'))");
    const articles = await listBevermannArticles(client, baseline);
    const current = id ? articles.find((item) => item.id === id) : null;
    if (id && !current) throw error('Bevermann-Artikel nicht gefunden', 404);
    if (current && revision !== current.revision) {
      throw error('Der Artikel wurde zwischenzeitlich geändert. Bitte die Liste neu laden.', 409);
    }

    const next = {
      ...current,
      ...updatedFields,
      aktiv: active ?? current?.aktiv ?? Boolean(updatedFields?.kunden_art_nr),
      sort_index: updatedFields?.sort_index ?? current?.sort_index
        ?? Math.min(1000000, (articles.at(-1)?.sort_index ?? 0) + 10),
    };
    if (next.aktiv && !next.kunden_art_nr) throw error('Für aktive Artikel ist eine Neufeld-Art.-Nr. erforderlich');
    for (const key of ['supplier_article_no', 'kunden_art_nr', 'ean']) {
      // Existing duplicate supplier numbers remain editable while they are being corrected.
      if (next[key] && next[key] !== current?.[key]
        && articles.some((item) => item.id !== id && item[key] === next[key])) {
        throw error('Bevermann-Art.-Nr., Neufeld-Art.-Nr. oder EAN ist bereits vergeben', 409);
      }
    }

    const { id: _id, revision: _revision, orderable: _orderable, ...snapshot } = next;
    const articleId = id ?? randomUUID();
    const newRevision = (current?.revision ?? 0) + 1;
    await client.query(
      `INSERT INTO "order".order_bevermann_article_revisions (article_id, revision, article, changed_by)
       VALUES ($1, $2, $3::jsonb, $4)`,
      [articleId, newRevision, JSON.stringify(snapshot), user]
    );
    await client.query('COMMIT');
    return bevermannArticleDto({ ...snapshot, id: articleId, revision: newRevision });
  } catch (failure) {
    try { await client.query('ROLLBACK'); } catch {}
    throw failure;
  } finally {
    client.release();
  }
}

async function saveBevermannPrices({ db, baseline, updates, user }) {
  if (!Array.isArray(updates) || updates.length === 0 || updates.length > 500) throw error('Keine gültigen Preisänderungen vorhanden');
  const ids = new Set();
  for (const update of updates) {
    if (!update?.id || ids.has(update.id) || !Number.isInteger(update.revision) || update.revision < 0) {
      throw error('Artikelzuordnung oder Artikelversion ist ungültig');
    }
    ids.add(update.id);
    priceToCents(update.ek_10_einzel);
    priceToCents(update.ek_einzel);
  }
  const client = await db.connect();
  try {
    await client.query('BEGIN');
    await client.query("SELECT pg_advisory_xact_lock(hashtext('order.bevermann_article_master'))");
    const articles = new Map((await listBevermannArticles(client, baseline)).map((item) => [item.id, item]));
    const changes = updates.map((update) => {
      const current = articles.get(update.id);
      if (!current || current.revision !== update.revision || current.ve_stueck !== update.ve_stueck) {
        throw error('Artikelstamm wurde geändert. Bitte die Preisliste erneut prüfen.', 409);
      }
      const { id, revision, orderable: _orderable, ...snapshot } = current;
      return { id, revision: revision + 1, snapshot: { ...snapshot, ek_cent: priceToCents(update.ek_einzel), ek_10_cent: priceToCents(update.ek_10_einzel) } };
    });
    for (const { id, revision, snapshot } of changes) {
      await client.query(
        `INSERT INTO "order".order_bevermann_article_revisions (article_id, revision, article, changed_by)
         VALUES ($1, $2, $3::jsonb, $4)`, [id, revision, JSON.stringify(snapshot), user]
      );
    }
    await client.query('COMMIT');
    return changes.map(({ id, revision, snapshot }) => bevermannArticleDto({ ...snapshot, id, revision }));
  } catch (failure) {
    try { await client.query('ROLLBACK'); } catch {}
    throw failure;
  } finally { client.release(); }
}

module.exports = { bevermannArticleDto, listBevermannArticles, normalizeBevermannArticle, priceToCents, saveBevermannArticle, saveBevermannPrices };
