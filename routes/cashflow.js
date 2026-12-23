const { branchOrderSql } = require('../lib/branchOrder');
// routes/cashflow.js – Cashflow Endpoints
// Zweck:
// - Jahresübersicht für Cashflow-Dashboard bereitstellen
// - Kategorieauswertung für Cashflow-Dashboard bereitstellen
// - KPI-Auswertung für Cashflow-Dashboard bereitstellen
// - Buchungsübersicht bereitstellen
// - Fast-Booking-Buchungen speichern
// - Unternehmensbuchungen automatisch auf Filialen verteilen
// - Bestehende Buchungen aktualisieren
// - Bestehende Buchungen löschen
// - Rechnungsdaten bei Ausgaben verwalten
// - Avis- und Rechnungsnummern gemeinsam durchsuchen
// - Einzelrechnungen und vollständige Avis buchen
// - Negative Ausgaben als Gutschriften zulassen
// - Optionaler bisKw-Filter für Zeitraumvergleiche
// - Zugriff nur für Admin, Supervisor und Geschäftsführer
// - Saldo wird serverseitig über cashflow.kategorien.typ berechnet

const express = require('express');
const { getIsoWeeksInYear } = require('../lib/isoCalendar');
const crypto = require('crypto');
const router = express.Router();

const pool = require('../db');
const verifyToken = require('../middleware/verifyToken');
const {
  calculatePaymentAmount,
  calculatePlannedAmount,
  normalizeSkontoRate,
} = require('../lib/cashflowInvoicePayments');
const {
  parseAmountToCents,
} = require('../lib/cashflowAmountSearch');

const { amountSearchQuery, buildSqlAmountSuggestions } = require('../lib/cashflowAmountSearchSql');
const { validateCategoryCorrection } = require('../lib/cashflowCategoryCorrection');

const ALLOWED_ROLES = new Set(['Admin', 'Supervisor', 'Geschäftsführer']);
const ALLOWED_TAGS = new Set(['Mo', 'Di', 'Mi', 'Do', 'Fr', 'Sa', 'So']);

const STORED_FILIALEN = [
  'Unternehmen',
  'Verwaltung',
  'Ahaus',
  'Münster',
  'Telgte',
  'Vreden',
];

const SPLIT_FILIALEN = ['Ahaus', 'Münster', 'Telgte', 'Vreden'];

const ALLOWED_FAST_BOOKING_FILIALEN = new Set([
  ...STORED_FILIALEN,
  'Unternehmen',
]);

const ALLOWED_STORED_FILIALEN = new Set(STORED_FILIALEN);
const ALLOWED_EINTRAG_TYPEN = new Set(['betrag', 'feiertag']);
const ALLOWED_STATUS = new Set(['angekuendigt', 'gebucht']);
const ALLOWED_ZAHLUNGSARTEN = new Set(['abbuchung', 'ueberweisung']);

function requireCashflowAccess(req, res, next) {
  const role = req.user?.role;

  if (!ALLOWED_ROLES.has(role)) {
    return res.status(403).json({
      message:
        'Zugriff verweigert. Erforderliche Rolle: Admin, Supervisor oder Geschäftsführer.',
    });
  }

  next();
}

function isValidUuid(value) {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(
    String(value || '').trim()
  );
}

function splitAmountToFilialen(betrag) {
  const numericAmount = Number(betrag);
  const sign = numericAmount < 0 ? -1 : 1;
  const absoluteCents = Math.abs(Math.round(numericAmount * 100));
  const base = Math.floor(absoluteCents / SPLIT_FILIALEN.length);
  const remainder = absoluteCents % SPLIT_FILIALEN.length;

  return SPLIT_FILIALEN.map((filiale, index) => ({
    filiale,
    betrag: (sign * (base + (index < remainder ? 1 : 0))) / 100,
  }));
}

function normalizeOptionalText(value) {
  if (value === undefined) return undefined;
  if (value === null || String(value).trim() === '') return null;
  return String(value).trim();
}

function parseOptionalIsoDate(value) {
  if (value === undefined) return { provided: false, value: undefined };
  if (value === null || String(value).trim() === '') {
    return { provided: true, value: null };
  }

  const normalized = String(value).trim();

  if (!/^\d{4}-\d{2}-\d{2}$/.test(normalized)) {
    return { provided: true, value: NaN };
  }

  return { provided: true, value: normalized };
}

function deriveGroupedStatus(rows) {
  if (!Array.isArray(rows) || rows.length === 0) return 'angekuendigt';

  const bookedCount = rows.filter((row) => row.status === 'gebucht').length;

  if (bookedCount === 0) return 'angekuendigt';
  if (bookedCount === rows.length) return 'gebucht';
  return 'teilweise_gebucht';
}

function parseJahrParam(req, res) {
  const jahr = Number(req.query?.jahr);

  if (!Number.isInteger(jahr) || jahr < 2000 || jahr > 2100) {
    res.status(400).json({
      message: 'Ungültiges Jahr. Erwartet wird z. B. ?jahr=2024',
    });
    return null;
  }

  return jahr;
}

function parseBisKwParam(req, res, jahr) {
  if (
    req.query?.bisKw === undefined ||
    req.query?.bisKw === null ||
    req.query?.bisKw === ''
  ) {
    return null;
  }

  const bisKw = Number(req.query.bisKw);

  if (!Number.isInteger(bisKw) || bisKw < 1 || bisKw > getIsoWeeksInYear(jahr)) {
    res.status(400).json({
      message: 'Ungültige bisKw. Erwartet wird z. B. &bisKw=18',
    });
    return false;
  }

  return bisKw;
}

function buildBisKwFilter(bisKw, params) {
  if (bisKw === null) return '';

  params.push(bisKw);
  return `AND b.kw <= $${params.length}`;
}

function parseFastBookingPayload(req, res) {
  const jahr = Number(req.body?.jahr);
  const kw = Number(req.body?.kw);
  const tag = String(req.body?.tag || '').trim();
  const kategorieId = Number(req.body?.kategorie_id ?? req.body?.kategorieId);
  const filiale = String(req.body?.filiale || '').trim();
  const eintragTyp = String(req.body?.eintrag_typ || 'betrag').trim();
  const notizRaw = req.body?.notiz;
  const notiz =
    notizRaw === undefined || notizRaw === null || String(notizRaw).trim() === ''
      ? null
      : String(notizRaw).trim();

  if (!Number.isInteger(jahr) || jahr < 2000 || jahr > 2100) {
    res.status(400).json({ message: 'Ungültiges Jahr.' });
    return null;
  }

  if (!Number.isInteger(kw) || kw < 1 || kw > 53) {
    res.status(400).json({ message: 'Ungültige KW.' });
    return null;
  }

  if (!ALLOWED_TAGS.has(tag)) {
    res.status(400).json({
      message: 'Ungültiger Tag. Erlaubt sind Mo, Di, Mi, Do, Fr, Sa, So.',
    });
    return null;
  }

  if (!Number.isInteger(kategorieId) || kategorieId < 1) {
    res.status(400).json({ message: 'Ungültige Kategorie.' });
    return null;
  }

  if (!ALLOWED_FAST_BOOKING_FILIALEN.has(filiale)) {
    res.status(400).json({
      message:
        'Ungültige Filiale. Erlaubt sind Verwaltung, Unternehmen, Ahaus, Münster, Telgte und Vreden.',
    });
    return null;
  }

  if (!ALLOWED_EINTRAG_TYPEN.has(eintragTyp)) {
    res.status(400).json({
      message: 'Ungültiger Eintragstyp. Erlaubt sind betrag und feiertag.',
    });
    return null;
  }

  let betrag = 0;
  let rechnungsbetragBrutto = null;
  let skontoProzent = 0;

  if (eintragTyp === 'betrag') {
    betrag = Number(req.body?.betrag);

    if (!Number.isFinite(betrag) || betrag === 0) {
      res.status(400).json({
        message: 'Ungültiger Betrag. Erwartet wird eine Zahl ungleich 0.',
      });
      return null;
    }

    if (req.body?.rechnungsbetrag_brutto !== undefined) {
      rechnungsbetragBrutto = Number(req.body.rechnungsbetrag_brutto);
      try {
        skontoProzent = normalizeSkontoRate(req.body?.skonto_prozent) ?? 0;
        betrag = calculatePlannedAmount(rechnungsbetragBrutto, skontoProzent);
      } catch (error) {
        res.status(400).json({ message: error.message });
        return null;
      }
    }
  }

  if (eintragTyp === 'feiertag') {
    betrag = 0;
  }

  return {
    jahr,
    kw,
    tag,
    kategorieId,
    filiale,
    betrag,
    rechnungsbetragBrutto,
    skontoProzent,
    eintragTyp,
    notiz,
  };
}

function parseUpdateBuchungPayload(req, res) {
  const kategorieRaw = req.body?.kategorie_id ?? req.body?.kategorieId;
  const kategorieProvided = kategorieRaw !== undefined && kategorieRaw !== null && kategorieRaw !== '';
  const kategorieId = kategorieProvided ? Number(kategorieRaw) : undefined;
  const status =
    req.body?.status === undefined || req.body?.status === null
      ? undefined
      : String(req.body.status).trim();

  const notiz =
    req.body?.notiz === undefined ||
    req.body?.notiz === null ||
    String(req.body.notiz).trim() === ''
      ? null
      : String(req.body.notiz).trim();

  const filiale =
    req.body?.filiale === undefined || req.body?.filiale === null
      ? undefined
      : String(req.body.filiale).trim();

  const eintragTyp =
    req.body?.eintrag_typ === undefined || req.body?.eintrag_typ === null
      ? undefined
      : String(req.body.eintrag_typ).trim();

  const jahrRaw = req.body?.jahr;
  const jahrProvided = jahrRaw !== undefined && jahrRaw !== null && jahrRaw !== '';
  const jahr = jahrProvided ? Number(jahrRaw) : undefined;

  const kwRaw = req.body?.kw;
  const kwProvided = kwRaw !== undefined && kwRaw !== null && kwRaw !== '';
  const kw = kwProvided ? Number(kwRaw) : undefined;

  const tag =
    req.body?.tag === undefined || req.body?.tag === null
      ? undefined
      : String(req.body.tag).trim();

  const betragRaw = req.body?.betrag;
  const betragProvided =
    betragRaw !== undefined && betragRaw !== null && betragRaw !== '';
  const betrag = betragProvided ? Number(betragRaw) : undefined;

  const rechnungsnummer = normalizeOptionalText(req.body?.rechnungsnummer);
  const rechnungsdatumParsed = parseOptionalIsoDate(req.body?.rechnungsdatum);
  const datumParsed = parseOptionalIsoDate(req.body?.datum);
  const avisNummer = normalizeOptionalText(req.body?.avis_nummer);
  const zahlungsart = normalizeOptionalText(req.body?.zahlungsart);
  const grossProvided = req.body?.rechnungsbetrag_brutto !== undefined;
  const grossAmount = grossProvided && req.body.rechnungsbetrag_brutto !== null
    ? Number(req.body.rechnungsbetrag_brutto)
    : null;
  const skontoProvided = req.body?.skonto_prozent !== undefined;
  let skontoProzent;

  try {
    skontoProzent = skontoProvided
      ? normalizeSkontoRate(req.body.skonto_prozent)
      : undefined;
  } catch (error) {
    res.status(400).json({ message: error.message });
    return null;
  }

  if (rechnungsdatumParsed.provided && Number.isNaN(rechnungsdatumParsed.value)) {
    res.status(400).json({
      message: 'Ungültiges Rechnungsdatum. Erwartet wird YYYY-MM-DD.',
    });
    return null;
  }
  if (datumParsed.provided && Number.isNaN(datumParsed.value)) {
    res.status(400).json({ message: 'Ungültiges Buchungsdatum. Erwartet wird YYYY-MM-DD.' });
    return null;
  }
  if (grossProvided && grossAmount !== null && (!Number.isFinite(grossAmount) || grossAmount === 0)) {
    res.status(400).json({ message: 'Ungültiger Original-Rechnungsbetrag.' });
    return null;
  }

  if (
    zahlungsart !== undefined &&
    zahlungsart !== null &&
    !ALLOWED_ZAHLUNGSARTEN.has(zahlungsart)
  ) {
    res.status(400).json({
      message: 'Ungültige Zahlungsart. Erlaubt sind abbuchung und ueberweisung.',
    });
    return null;
  }

  if (status !== undefined && !ALLOWED_STATUS.has(status)) {
    res.status(400).json({
      message: 'Ungültiger Status. Erlaubt sind angekuendigt und gebucht.',
    });
    return null;
  }

  if (filiale !== undefined && !ALLOWED_STORED_FILIALEN.has(filiale)) {
    res.status(400).json({
      message:
        'Ungültige Filiale. Erlaubt sind Unternehmen, Verwaltung, Ahaus, Münster, Telgte und Vreden.',
    });
    return null;
  }

  if (eintragTyp !== undefined && !ALLOWED_EINTRAG_TYPEN.has(eintragTyp)) {
    res.status(400).json({
      message: 'Ungültiger Eintragstyp. Erlaubt sind betrag und feiertag.',
    });
    return null;
  }

  if (jahrProvided && (!Number.isInteger(jahr) || jahr < 2000 || jahr > 2100)) {
    res.status(400).json({ message: 'Ungültiges Jahr.' });
    return null;
  }

  if (kwProvided && (!Number.isInteger(kw) || kw < 1 || kw > 53)) {
    res.status(400).json({ message: 'Ungültige KW.' });
    return null;
  }

  if (tag !== undefined && !ALLOWED_TAGS.has(tag)) {
    res.status(400).json({
      message: 'Ungültiger Tag. Erlaubt sind Mo, Di, Mi, Do, Fr, Sa, So.',
    });
    return null;
  }

  if (betragProvided && !Number.isFinite(betrag)) {
    res.status(400).json({
      message: 'Ungültiger Betrag.',
    });
    return null;
  }

  if (kategorieProvided && (!Number.isInteger(kategorieId) || kategorieId < 1)) {
    res.status(400).json({ message: 'Ungültige Kategorie.' });
    return null;
  }

  if (eintragTyp === 'betrag' && betragProvided && betrag === 0) {
    res.status(400).json({
      message: 'Bei Eintragstyp betrag muss der Betrag ungleich 0 sein.',
    });
    return null;
  }

  if (
    !kategorieProvided &&
    status === undefined &&
    req.body?.notiz === undefined &&
    filiale === undefined &&
    eintragTyp === undefined &&
    !jahrProvided &&
    !kwProvided &&
    tag === undefined &&
    !betragProvided &&
    rechnungsnummer === undefined &&
    !rechnungsdatumParsed.provided &&
    avisNummer === undefined &&
    zahlungsart === undefined
    && !datumParsed.provided
    && !grossProvided
    && !skontoProvided
  ) {
    res.status(400).json({
      message: 'Keine gültigen Änderungsdaten übergeben.',
    });
    return null;
  }

  return {
    kategorieId,
    status,
    notiz,
    filiale,
    eintragTyp,
    jahr,
    kw,
    tag,
    betrag,
    updateStatus: status !== undefined,
    updateKategorie: kategorieProvided,
    updateNotiz: req.body?.notiz !== undefined,
    updateFiliale: filiale !== undefined,
    updateEintragTyp: eintragTyp !== undefined,
    updateJahr: jahrProvided,
    updateKw: kwProvided,
    updateTag: tag !== undefined,
    rechnungsnummer,
    rechnungsdatum: rechnungsdatumParsed.value,
    avisNummer,
    zahlungsart,
    datum: datumParsed.value,
    grossAmount,
    skontoProzent,
    updateBetrag: betragProvided,
    updateRechnungsnummer: rechnungsnummer !== undefined,
    updateRechnungsdatum: rechnungsdatumParsed.provided,
    updateAvisNummer: avisNummer !== undefined,
    updateZahlungsart: zahlungsart !== undefined,
    updateDatum: datumParsed.provided,
    updateGrossAmount: grossProvided,
    updateSkonto: skontoProvided,
  };
}

// POST /api/cashflow/buchungen
router.post('/buchungen', verifyToken(), requireCashflowAccess, async (req, res) => {
  const payload = parseFastBookingPayload(req, res);
  if (payload === null) return;

  try {
    const kategorieCheck = await pool.query(
      `
      SELECT
        id,
        name,
        typ
      FROM cashflow.kategorien
      WHERE id = $1
        AND aktiv = true
      `,
      [payload.kategorieId]
    );

    if (kategorieCheck.rowCount === 0) {
      return res.status(400).json({
        message: 'Kategorie existiert nicht oder ist nicht aktiv.',
      });
    }

    const erstelltVon = req.user?.name || req.user?.id || 'system';

    const isEinnahme =
      String(kategorieCheck.rows[0].typ || '').trim() === 'Einnahme';

    if (payload.eintragTyp === 'betrag') {
      if (isEinnahme && payload.betrag <= 0) {
        return res.status(400).json({
          message: 'Einnahmen müssen größer 0 sein.',
        });
      }

      if (!isEinnahme && payload.betrag === 0) {
        return res.status(400).json({
          message: 'Ausgaben und Gutschriften müssen ungleich 0 sein.',
        });
      }
    }

    const isUnternehmenssplit =
      payload.filiale === 'Unternehmen' && !isEinnahme;

    const targets = isUnternehmenssplit
      ? splitAmountToFilialen(payload.betrag)
      : [{ filiale: payload.filiale, betrag: payload.betrag }];
    const grossTargets = payload.rechnungsbetragBrutto === null
      ? []
      : isUnternehmenssplit
        ? splitAmountToFilialen(payload.rechnungsbetragBrutto)
        : [{ filiale: payload.filiale, betrag: payload.rechnungsbetragBrutto }];

    const buchungsgruppeId = isUnternehmenssplit
      ? crypto.randomUUID()
      : null;

    const insertedRows = [];
    const client = await pool.connect();

    try {
      await client.query('BEGIN');

      for (const target of targets) {
        const result = await client.query(
          `
          INSERT INTO cashflow.buchungen (
            jahr,
            kw,
            datum,
            tag,
            kategorie_id,
            betrag,
            quelle,
            quelle_zeile,
            erstellt_von,
            filiale,
            status,
            notiz,
            eintrag_typ,
            rechnungsnummer,
            rechnungsdatum,
            avis_nummer,
            zahlungsart,
            buchungsgruppe_id,
            rechnungsbetrag_brutto,
            skonto_prozent
          )
          VALUES (
            $1,
            $2,
            NULL,
            $3,
            $4,
            $5,
            'fast_booking',
            NULL,
            $6,
            $7,
            'angekuendigt',
            $8,
            $9,
            NULL,
            NULL,
            NULL,
            NULL,
            $10,
            $11,
            $12
          )
          RETURNING
            id,
            jahr,
            kw,
            datum,
            tag,
            kategorie_id,
            betrag,
            quelle,
            quelle_zeile,
            erstellt_von,
            erstellt_am,
            geaendert_am,
            filiale,
            status,
            notiz,
            eintrag_typ,
            rechnungsnummer,
            rechnungsdatum,
            avis_nummer,
            zahlungsart,
            buchungsgruppe_id,
            rechnungsbetrag_brutto,
            skonto_prozent,
            skonto_genutzt,
            zahlungsdatum,
            zahlbetrag
          `,
          [
            payload.jahr,
            payload.kw,
            payload.tag,
            payload.kategorieId,
            payload.eintragTyp === 'feiertag' ? 0 : target.betrag,
            erstelltVon,
            target.filiale,
            isUnternehmenssplit
              ? payload.notiz || 'Unternehmensverteilung'
              : payload.notiz,
            payload.eintragTyp,
            buchungsgruppeId,
            grossTargets.find((item) => item.filiale === target.filiale)?.betrag ?? null,
            payload.skontoProzent,
          ]
        );

        insertedRows.push({
          ...result.rows[0],
          kategorie: kategorieCheck.rows[0].name,
          typ: kategorieCheck.rows[0].typ,
        });
      }

      await client.query('COMMIT');
    } catch (err) {
      try {
        await client.query('ROLLBACK');
      } catch (rollbackErr) {
        console.error('Rollback-Fehler POST /api/cashflow/buchungen:', rollbackErr);
      }

      throw err;
    } finally {
      client.release();
    }

    return res.status(201).json({
      message:
        isUnternehmenssplit
          ? 'Cashflow-Unternehmensbuchung verteilt gespeichert.'
          : 'Cashflow-Buchung gespeichert.',
      buchung: insertedRows[0],
      buchungen: insertedRows,
    });
  } catch (err) {
    console.error('Fehler POST /api/cashflow/buchungen:', err);

    return res.status(500).json({
      message: 'Serverfehler beim Speichern der Cashflow-Buchung.',
    });
  }
});

// PATCH /api/cashflow/buchungen/:id
router.patch('/buchungen/:id', verifyToken(), requireCashflowAccess, async (req, res) => {
  const id = String(req.params?.id || '').trim();

  if (!isValidUuid(id)) {
    return res.status(400).json({
      message: 'Ungültige Buchungs-ID.',
    });
  }

  const payload = parseUpdateBuchungPayload(req, res);
  if (payload === null) return;

  let client;

  try {
    client = await pool.connect();
    await client.query('BEGIN');

    const currentResult = await client.query(
      `
      SELECT
        b.kategorie_id,
        b.status,
        b.betrag,
        b.planbetrag,
        b.eintrag_typ,
        b.buchungsgruppe_id,
        b.rechnungsbetrag_brutto,
        b.skonto_prozent,
        b.qlik_aggregate_value_id,
        k.typ
      FROM cashflow.buchungen b
      JOIN cashflow.kategorien k
        ON k.id = b.kategorie_id
      WHERE b.id = $1
      FOR UPDATE OF b
      `,
      [id]
    );

    if (currentResult.rowCount === 0) {
      await client.query('ROLLBACK');

      return res.status(404).json({
        message: 'Cashflow-Buchung nicht gefunden.',
      });
    }

    const current = currentResult.rows[0];
    const isEinnahme = current.typ === 'Einnahme';

    if (current.qlik_aggregate_value_id) {
      await client.query('ROLLBACK');
      return res.status(409).json({
        message: 'Qlik-verifizierte Einnahmen sind unveränderlich. Eine Korrektur benötigt einen eigenen nachvollziehbaren Prüfvorgang.',
      });
    }

    if (payload.updateKategorie) {
      const targetCategoryResult = await client.query(
        `SELECT id, name, typ
         FROM cashflow.kategorien
         WHERE id = $1 AND aktiv = true`,
        [payload.kategorieId]
      );

      if (targetCategoryResult.rowCount === 0) {
        await client.query('ROLLBACK');
        return res.status(400).json({ message: 'Die Zielkategorie existiert nicht oder ist inaktiv.' });
      }

      const categoryError = validateCategoryCorrection({
        currentCategoryId: current.kategorie_id,
        targetCategoryId: payload.kategorieId,
        currentType: current.typ,
        targetType: targetCategoryResult.rows[0].typ,
      });

      if (categoryError) {
        await client.query('ROLLBACK');
        return res.status(400).json({ message: categoryError });
      }
    }

    const hasInvoiceFieldUpdate =
      payload.updateRechnungsnummer ||
      payload.updateRechnungsdatum ||
      payload.updateAvisNummer ||
      payload.updateZahlungsart ||
      payload.updateGrossAmount ||
      payload.updateSkonto;

    if (isEinnahme && hasInvoiceFieldUpdate) {
      await client.query('ROLLBACK');

      return res.status(400).json({
        message: 'Rechnungsdaten sind ausschließlich bei Ausgaben zulässig.',
      });
    }

    const effectiveEintragTyp = payload.updateEintragTyp
      ? payload.eintragTyp
      : current.eintrag_typ;

    if (payload.updateBetrag && effectiveEintragTyp === 'betrag') {
      if (isEinnahme && payload.betrag <= 0) {
        await client.query('ROLLBACK');

        return res.status(400).json({
          message: 'Einnahmen müssen größer 0 sein.',
        });
      }

      if (!isEinnahme && payload.betrag === 0) {
        await client.query('ROLLBACK');

        return res.status(400).json({
          message: 'Ausgaben und Gutschriften müssen ungleich 0 sein.',
        });
      }
    }

    const hasGroupedFieldUpdate =
      payload.updateNotiz || hasInvoiceFieldUpdate;

    const updateSharedFieldsOnSelectedRow =
      current.buchungsgruppe_id === null;

    const statuswechselZuGebucht =
      isEinnahme &&
      current.status === 'angekuendigt' &&
      payload.status === 'gebucht';

    const updateResult = await client.query(
      `
      UPDATE cashflow.buchungen b
      SET
        kategorie_id = CASE WHEN $27::boolean THEN $28 ELSE b.kategorie_id END,
        status = CASE WHEN $2::boolean THEN $3 ELSE b.status END,
        notiz = CASE WHEN $4::boolean AND $26::boolean THEN $5 ELSE b.notiz END,
        filiale = CASE WHEN $6::boolean THEN $7 ELSE b.filiale END,
        eintrag_typ = CASE WHEN $8::boolean THEN $9 ELSE b.eintrag_typ END,
        jahr = CASE WHEN $10::boolean THEN $11 ELSE b.jahr END,
        kw = CASE WHEN $12::boolean THEN $13 ELSE b.kw END,
        tag = CASE WHEN $14::boolean THEN $15 ELSE b.tag END,
        betrag = CASE
          WHEN $8::boolean AND $9 = 'feiertag' THEN 0
          WHEN $16::boolean THEN $17
          ELSE b.betrag
        END,
        rechnungsnummer = CASE WHEN $18::boolean AND $26::boolean THEN $19 ELSE b.rechnungsnummer END,
        rechnungsdatum = CASE WHEN $20::boolean AND $26::boolean THEN $21::date ELSE b.rechnungsdatum END,
        avis_nummer = CASE WHEN $22::boolean AND $26::boolean THEN $23 ELSE b.avis_nummer END,
        zahlungsart = CASE WHEN $24::boolean AND $26::boolean THEN $25 ELSE b.zahlungsart END,
        geaendert_am = NOW()
      FROM cashflow.kategorien k
      WHERE b.id = $1
        AND b.qlik_aggregate_value_id IS NULL
        AND k.id = b.kategorie_id
        AND k.aktiv = true
      RETURNING
        b.id,
        b.betrag
      `,
      [
        id,
        payload.updateStatus,
        payload.status || null,
        payload.updateNotiz,
        payload.notiz,
        payload.updateFiliale,
        payload.filiale || null,
        payload.updateEintragTyp,
        payload.eintragTyp || null,
        payload.updateJahr,
        payload.jahr ?? null,
        payload.updateKw,
        payload.kw ?? null,
        payload.updateTag,
        payload.tag || null,
        payload.updateBetrag,
        payload.betrag ?? null,
        payload.updateRechnungsnummer,
        payload.rechnungsnummer,
        payload.updateRechnungsdatum,
        payload.rechnungsdatum ?? null,
        payload.updateAvisNummer,
        payload.avisNummer,
        payload.updateZahlungsart,
        payload.zahlungsart,
        updateSharedFieldsOnSelectedRow,
        payload.updateKategorie,
        payload.kategorieId ?? null,
      ]
    );

    if (updateResult.rowCount === 0) {
      await client.query('ROLLBACK');

      return res.status(404).json({
        message: 'Cashflow-Buchung nicht gefunden.',
      });
    }

    if (payload.updateDatum) {
      await client.query(
        'UPDATE cashflow.buchungen SET datum = $2::date, geaendert_am = NOW() WHERE id = $1',
        [id, payload.datum]
      );
    }

    if (payload.updateGrossAmount || payload.updateSkonto) {
      const effectiveGross = payload.updateGrossAmount
        ? payload.grossAmount
        : current.rechnungsbetrag_brutto;
      const effectiveSkonto = payload.updateSkonto
        ? payload.skontoProzent
        : Number(current.skonto_prozent || 0);
      const plannedAmount = effectiveGross === null
        ? null
        : calculatePlannedAmount(effectiveGross, effectiveSkonto);
      const targetColumn = current.buchungsgruppe_id === null ? 'id' : 'buchungsgruppe_id';
      const targetValue = current.buchungsgruppe_id === null ? id : current.buchungsgruppe_id;

      await client.query(
        `UPDATE cashflow.buchungen
         SET rechnungsbetrag_brutto = $2,
             skonto_prozent = $3,
             betrag = CASE WHEN status = 'angekuendigt' AND $4::numeric IS NOT NULL THEN $4 ELSE betrag END,
             geaendert_am = NOW()
         WHERE ${targetColumn} = $1`,
        [targetValue, effectiveGross, effectiveSkonto, plannedAmount]
      );
    }

    if (current.buchungsgruppe_id !== null && hasGroupedFieldUpdate) {
      await client.query(
        `
        UPDATE cashflow.buchungen
        SET
          notiz = CASE WHEN $2::boolean THEN $3 ELSE notiz END,
          rechnungsnummer = CASE WHEN $4::boolean THEN $5 ELSE rechnungsnummer END,
          rechnungsdatum = CASE WHEN $6::boolean THEN $7::date ELSE rechnungsdatum END,
          avis_nummer = CASE WHEN $8::boolean THEN $9 ELSE avis_nummer END,
          zahlungsart = CASE WHEN $10::boolean THEN $11 ELSE zahlungsart END,
          rechnungsbetrag_brutto = CASE WHEN $12::boolean THEN $13 ELSE rechnungsbetrag_brutto END,
          skonto_prozent = CASE WHEN $14::boolean THEN $15 ELSE skonto_prozent END,
          geaendert_am = NOW()
        WHERE buchungsgruppe_id = $1
        `,
        [
          current.buchungsgruppe_id,
          payload.updateNotiz,
          payload.notiz,
          payload.updateRechnungsnummer,
          payload.rechnungsnummer,
          payload.updateRechnungsdatum,
          payload.rechnungsdatum ?? null,
          payload.updateAvisNummer,
          payload.avisNummer,
          payload.updateZahlungsart,
          payload.zahlungsart,
          payload.updateGrossAmount,
          payload.grossAmount,
          payload.updateSkonto,
          payload.skontoProzent,
        ]
      );
    }

    if (statuswechselZuGebucht) {
      const neuerBetrag = Number(updateResult.rows[0].betrag);
      const planbetrag = Number(current.betrag);
      const abweichungBetrag = neuerBetrag - planbetrag;
      const abweichungProzent =
        planbetrag > 0 ? (abweichungBetrag / planbetrag) * 100 : null;

      await client.query(
        `
        UPDATE cashflow.buchungen
        SET
          planbetrag = $2,
          abweichung_betrag = $3,
          abweichung_prozent = $4,
          geaendert_am = NOW()
        WHERE id = $1
        `,
        [id, planbetrag, abweichungBetrag, abweichungProzent]
      );
    }

    const result = await client.query(
      `
      SELECT
        b.id,
        b.jahr,
        b.kw,
        b.datum,
        b.tag,
        b.kategorie_id,
        k.name AS kategorie,
        k.typ,
        b.betrag,
        b.quelle,
        b.quelle_zeile,
        b.erstellt_von,
        b.erstellt_am,
        b.geaendert_am,
        b.filiale,
        b.status,
        b.notiz,
        b.eintrag_typ,
        b.planbetrag,
        b.abweichung_betrag,
        b.abweichung_prozent,
        b.rechnungsnummer,
        b.rechnungsdatum,
        b.avis_nummer,
        b.zahlungsart,
        b.buchungsgruppe_id,
        b.rechnungsbetrag_brutto,
        b.skonto_prozent,
        b.skonto_genutzt,
        b.zahlungsdatum,
        b.zahlbetrag
      FROM cashflow.buchungen b
      JOIN cashflow.kategorien k
        ON k.id = b.kategorie_id
      WHERE b.id = $1
      `,
      [id]
    );

    await client.query('COMMIT');

    return res.json({
      message:
        current.buchungsgruppe_id !== null && hasGroupedFieldUpdate
          ? 'Cashflow-Buchung und gemeinsame Rechnungsdaten aktualisiert.'
          : 'Cashflow-Buchung aktualisiert.',
      buchung: result.rows[0],
    });
  } catch (err) {
    if (client) {
      try {
        await client.query('ROLLBACK');
      } catch (rollbackErr) {
        console.error('Rollback-Fehler PATCH /api/cashflow/buchungen/:id:', rollbackErr);
      }
    }

    console.error('Fehler PATCH /api/cashflow/buchungen/:id:', err);

    return res.status(500).json({
      message: 'Serverfehler beim Aktualisieren der Cashflow-Buchung.',
    });
  } finally {
    if (client) client.release();
  }
});

// DELETE /api/cashflow/buchungen/:id
router.delete('/buchungen/:id', verifyToken(), requireCashflowAccess, async (req, res) => {
  const id = String(req.params?.id || '').trim();

  if (!isValidUuid(id)) {
    return res.status(400).json({
      message: 'Ungültige Buchungs-ID.',
    });
  }

  try {
    const result = await pool.query(
      `
      DELETE FROM cashflow.buchungen b
      USING cashflow.kategorien k
      WHERE b.id = $1
        AND b.qlik_aggregate_value_id IS NULL
        AND k.id = b.kategorie_id
        AND k.aktiv = true
      RETURNING
        b.id,
        b.jahr,
        b.kw,
        b.datum,
        b.tag,
        b.kategorie_id,
        k.name AS kategorie,
        k.typ,
        b.betrag,
        b.quelle,
        b.quelle_zeile,
        b.erstellt_von,
        b.erstellt_am,
        b.geaendert_am,
        b.filiale,
        b.status,
        b.notiz,
        b.eintrag_typ,
        b.rechnungsnummer,
        b.rechnungsdatum,
        b.avis_nummer,
        b.zahlungsart,
        b.buchungsgruppe_id
      `,
      [id]
    );

    if (result.rowCount === 0) {
      return res.status(404).json({
        message: 'Cashflow-Buchung nicht gefunden.',
      });
    }

    return res.json({
      message: 'Cashflow-Buchung gelöscht.',
      buchung: result.rows[0],
    });
  } catch (err) {
    console.error('Fehler DELETE /api/cashflow/buchungen/:id:', err);

    return res.status(500).json({
      message: 'Serverfehler beim Löschen der Cashflow-Buchung.',
    });
  }
});


// GET /api/cashflow/buchungen/suche?suchwert=...
router.get('/buchungen/suche', verifyToken(), requireCashflowAccess, async (req, res) => {
  const suchwert = String(req.query?.suchwert || '').trim();
  const suchtyp = String(req.query?.typ || 'rechnung').trim();

  if (!suchwert) {
    return res.status(400).json({
      message: 'suchwert fehlt.',
    });
  }
  if (!['rechnung', 'avis', 'betrag'].includes(suchtyp)) {
    return res.status(400).json({ message: 'Ungültiger Suchtyp.' });
  }

  let targetCents = null;
  if (suchtyp === 'betrag') {
    try {
      targetCents = parseAmountToCents(suchwert);
    } catch (error) {
      return res.status(400).json({ message: error.message });
    }
  }

  try {
    const result = suchtyp === 'betrag'
      ? await pool.query(amountSearchQuery, [targetCents])
      : await pool.query(
      `
      SELECT
        b.id,
        b.jahr,
        b.kw,
        b.datum,
        b.tag,
        b.kategorie_id,
        k.name AS kategorie,
        k.typ,
        b.betrag,
        b.filiale,
        b.status,
        b.notiz,
        b.eintrag_typ,
        b.rechnungsnummer,
        b.rechnungsdatum,
        b.avis_nummer,
        b.zahlungsart,
        b.buchungsgruppe_id,
        b.rechnungsbetrag_brutto,
        b.skonto_prozent,
        b.skonto_genutzt,
        b.zahlungsdatum,
        b.zahlbetrag,
        b.erstellt_von,
        b.erstellt_am,
        b.geaendert_am
      FROM cashflow.buchungen b
      JOIN cashflow.kategorien k
        ON k.id = b.kategorie_id
      WHERE k.aktiv = true
        AND k.typ = 'Ausgabe'
        AND COALESCE(b.eintrag_typ, 'betrag') = 'betrag'
        AND (($2 = 'avis' AND b.avis_nummer = $1)
          OR ($2 = 'rechnung' AND b.rechnungsnummer = $1))
      ORDER BY
        b.avis_nummer NULLS LAST,
        b.rechnungsdatum NULLS LAST,
        b.rechnungsnummer NULLS LAST,
        b.id
      `,
      [suchwert, suchtyp]
    );

    if (suchtyp === 'betrag') {
      const suggestions = buildSqlAmountSuggestions(result.rows, targetCents);
      return res.json({
        suchwert,
        suchtyp,
        suchbetrag: (targetCents / 100).toFixed(2),
        anzahl_treffer: suggestions.avis.length + suggestions.rechnungen.length,
        ...suggestions,
      });
    }

    const avisMap = new Map();

    for (const row of result.rows) {
      if (!row.avis_nummer) continue;

      if (!avisMap.has(row.avis_nummer)) {
        avisMap.set(row.avis_nummer, []);
      }

      avisMap.get(row.avis_nummer).push(row);
    }

    const avisTreffer = Array.from(avisMap.entries()).map(([avisNummer, rows]) => ({
      typ: 'avis',
      avis_nummer: avisNummer,
      anzahl_rechnungen: rows.length,
      gesamtsumme: rows
        .reduce((sum, row) => sum + Number(row.betrag || 0), 0)
        .toFixed(2),
      status: deriveGroupedStatus(rows),
      rechnungen: rows.map((row) => ({ ...row, typ: 'rechnung' })),
    }));

    const rechnungsTreffer = result.rows
      .filter((row) => row.rechnungsnummer === suchwert)
      .map((row) => ({ ...row, typ: 'rechnung' }));

    return res.json({
      suchwert,
      suchtyp,
      anzahl_treffer: avisTreffer.length + rechnungsTreffer.length,
      avis: avisTreffer,
      rechnungen: rechnungsTreffer,
    });
  } catch (err) {
    console.error('Fehler GET /api/cashflow/buchungen/suche:', err);

    return res.status(500).json({
      message: 'Serverfehler bei der Suche nach Betrag, Avis oder Rechnungsnummer.',
    });
  }
});

// GET /api/cashflow/buchungen/ueberweisungen?alle=1
router.get('/buchungen/ueberweisungen', verifyToken(), requireCashflowAccess, async (req, res) => {
  const includeBooked = String(req.query?.alle || '') === '1';

  try {
    const result = await pool.query(
      `SELECT
         b.id, b.jahr, b.kw, b.datum, b.tag, b.kategorie_id,
         k.name AS kategorie, b.betrag, b.filiale, b.status, b.notiz,
         b.eintrag_typ, b.rechnungsnummer, b.rechnungsdatum, b.avis_nummer,
         b.zahlungsart, b.buchungsgruppe_id, b.rechnungsbetrag_brutto,
         b.skonto_prozent, b.skonto_genutzt, b.zahlungsdatum, b.zahlbetrag,
         b.erstellt_von, b.erstellt_am, b.geaendert_am
       FROM cashflow.buchungen b
       JOIN cashflow.kategorien k ON k.id = b.kategorie_id
       WHERE k.aktiv = true
         AND k.typ = 'Ausgabe'
         AND b.zahlungsart = 'ueberweisung'
         AND ($1::boolean OR b.status = 'angekuendigt')
       ORDER BY COALESCE(b.datum, make_date(b.jahr, 1, 1)) ASC, b.jahr, b.kw, b.rechnungsnummer NULLS LAST`,
      [includeBooked]
    );

    return res.json({
      anzahl: result.rowCount,
      alle: includeBooked,
      ueberweisungen: result.rows,
    });
  } catch (err) {
    console.error('Fehler GET /api/cashflow/buchungen/ueberweisungen:', err);
    return res.status(500).json({ message: 'Überweisungen konnten nicht geladen werden.' });
  }
});

// POST /api/cashflow/buchungen/:id/bezahlen
router.post('/buchungen/:id/bezahlen', verifyToken(), requireCashflowAccess, async (req, res) => {
  const id = String(req.params?.id || '').trim();
  const zahlungsdatum = parseOptionalIsoDate(req.body?.zahlungsdatum);
  const skontoGenutzt = req.body?.skonto_genutzt;

  if (!isValidUuid(id)) {
    return res.status(400).json({ message: 'Ungültige Buchungs-ID.' });
  }
  if (!zahlungsdatum.provided || !zahlungsdatum.value || Number.isNaN(zahlungsdatum.value)) {
    return res.status(400).json({ message: 'Ein gültiges Überweisungsdatum ist erforderlich.' });
  }
  if (typeof skontoGenutzt !== 'boolean') {
    return res.status(400).json({ message: 'Skonto genutzt muss mit Ja oder Nein angegeben werden.' });
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const currentResult = await client.query(
      `SELECT b.*, k.typ
       FROM cashflow.buchungen b
       JOIN cashflow.kategorien k ON k.id = b.kategorie_id
       WHERE b.id = $1 AND k.aktiv = true AND k.typ = 'Ausgabe'
       FOR UPDATE OF b`,
      [id]
    );

    if (currentResult.rowCount === 0) {
      await client.query('ROLLBACK');
      return res.status(404).json({ message: 'Ausgabenbuchung nicht gefunden.' });
    }

    const current = currentResult.rows[0];
    if (current.zahlungsart !== 'ueberweisung') {
      await client.query('ROLLBACK');
      return res.status(400).json({ message: 'Die Buchung ist nicht als Überweisung gekennzeichnet.' });
    }

    const zahlbetrag = calculatePaymentAmount({
      grossAmount: current.rechnungsbetrag_brutto,
      plannedAmount: current.betrag,
      skontoRate: current.skonto_prozent || 0,
      useSkonto: skontoGenutzt,
    });
    const result = await client.query(
      `UPDATE cashflow.buchungen
       SET status = 'gebucht', zahlungsdatum = $2::date, zahlbetrag = $3,
           skonto_genutzt = $4, betrag = $3, geaendert_am = NOW()
       WHERE id = $1
       RETURNING *`,
      [id, zahlungsdatum.value, zahlbetrag, skontoGenutzt]
    );
    await client.query('COMMIT');

    return res.json({ message: 'Überweisung wurde als bezahlt markiert.', buchung: result.rows[0] });
  } catch (err) {
    try { await client.query('ROLLBACK'); } catch (rollbackErr) {
      console.error('Rollback-Fehler POST /api/cashflow/buchungen/:id/bezahlen:', rollbackErr);
    }
    console.error('Fehler POST /api/cashflow/buchungen/:id/bezahlen:', err);
    return res.status(500).json({ message: 'Überweisung konnte nicht gebucht werden.' });
  } finally {
    client.release();
  }
});

// POST /api/cashflow/buchungen/:id/buchen
router.post('/buchungen/:id/buchen', verifyToken(), requireCashflowAccess, async (req, res) => {
  const id = String(req.params?.id || '').trim();

  if (!isValidUuid(id)) {
    return res.status(400).json({
      message: 'Ungültige Buchungs-ID.',
    });
  }

  try {
    const result = await pool.query(
      `
      UPDATE cashflow.buchungen b
      SET
        status = 'gebucht',
        geaendert_am = NOW()
      FROM cashflow.kategorien k
      WHERE b.id = $1
        AND k.id = b.kategorie_id
        AND k.aktiv = true
        AND k.typ = 'Ausgabe'
      RETURNING
        b.id,
        b.rechnungsnummer,
        b.rechnungsdatum,
        b.avis_nummer,
        b.betrag,
        b.filiale,
        b.status,
        b.zahlungsart,
        b.buchungsgruppe_id,
        b.geaendert_am
      `,
      [id]
    );

    if (result.rowCount === 0) {
      return res.status(404).json({
        message: 'Ausgabenbuchung nicht gefunden.',
      });
    }

    return res.json({
      message: 'Rechnung wurde gebucht.',
      buchung: result.rows[0],
    });
  } catch (err) {
    console.error('Fehler POST /api/cashflow/buchungen/:id/buchen:', err);

    return res.status(500).json({
      message: 'Serverfehler beim Buchen der Rechnung.',
    });
  }
});

// POST /api/cashflow/avis/:avisNummer/buchen
router.post('/avis/:avisNummer/buchen', verifyToken(), requireCashflowAccess, async (req, res) => {
  const avisNummer = String(req.params?.avisNummer || '').trim();

  if (!avisNummer) {
    return res.status(400).json({
      message: 'Avis-Nummer fehlt.',
    });
  }

  const client = await pool.connect();

  try {
    await client.query('BEGIN');

    const rowsResult = await client.query(
      `
      SELECT
        b.id,
        b.status
      FROM cashflow.buchungen b
      JOIN cashflow.kategorien k
        ON k.id = b.kategorie_id
      WHERE b.avis_nummer = $1
        AND k.aktiv = true
        AND k.typ = 'Ausgabe'
      FOR UPDATE
      `,
      [avisNummer]
    );

    if (rowsResult.rowCount === 0) {
      await client.query('ROLLBACK');

      return res.status(404).json({
        message: 'Avis nicht gefunden.',
      });
    }

    const updateResult = await client.query(
      `
      UPDATE cashflow.buchungen b
      SET
        status = 'gebucht',
        geaendert_am = NOW()
      FROM cashflow.kategorien k
      WHERE b.avis_nummer = $1
        AND b.status = 'angekuendigt'
        AND k.id = b.kategorie_id
        AND k.aktiv = true
        AND k.typ = 'Ausgabe'
      RETURNING
        b.id,
        b.rechnungsnummer,
        b.rechnungsdatum,
        b.avis_nummer,
        b.betrag,
        b.filiale,
        b.status,
        b.zahlungsart,
        b.buchungsgruppe_id,
        b.geaendert_am
      `,
      [avisNummer]
    );

    await client.query('COMMIT');

    return res.json({
      message:
        updateResult.rowCount > 0
          ? 'Avis wurde vollständig gebucht.'
          : 'Avis war bereits vollständig gebucht.',
      avis_nummer: avisNummer,
      anzahl_rechnungen: rowsResult.rowCount,
      anzahl_neu_gebucht: updateResult.rowCount,
      status: 'gebucht',
      buchungen: updateResult.rows,
    });
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch (rollbackErr) {
      console.error('Rollback-Fehler POST /api/cashflow/avis/:avisNummer/buchen:', rollbackErr);
    }

    console.error('Fehler POST /api/cashflow/avis/:avisNummer/buchen:', err);

    return res.status(500).json({
      message: 'Serverfehler beim Buchen des Avis.',
    });
  } finally {
    client.release();
  }
});

// GET /api/cashflow/jahresuebersicht?jahr=2024
router.get('/jahresuebersicht', verifyToken(), requireCashflowAccess, async (req, res) => {
  const jahr = parseJahrParam(req, res);
  if (jahr === null) return;

  const bisKw = parseBisKwParam(req, res, jahr);
  if (bisKw === false) return;

  try {
    const params = [jahr];
    const bisKwFilter = buildBisKwFilter(bisKw, params);

    const result = await pool.query(
      `
      SELECT
        b.kw,
        COALESCE(SUM(CASE WHEN k.typ = 'Einnahme' THEN b.betrag ELSE 0 END), 0)::numeric(12,2) AS einnahmen,
        COALESCE(SUM(CASE WHEN k.typ = 'Ausgabe' THEN b.betrag ELSE 0 END), 0)::numeric(12,2) AS ausgaben,
        COALESCE(SUM(
          CASE
            WHEN k.typ = 'Einnahme' THEN b.betrag
            WHEN k.typ = 'Ausgabe' THEN -b.betrag
            ELSE 0
          END
        ), 0)::numeric(12,2) AS saldo
      FROM cashflow.buchungen b
      JOIN cashflow.kategorien k
        ON k.id = b.kategorie_id
      WHERE b.jahr = $1
        AND k.aktiv = true
        ${bisKwFilter}
      GROUP BY b.kw
      ORDER BY b.kw
      `,
      params
    );

    const maxKw = bisKw || getIsoWeeksInYear(jahr);

    const alleWochen = Array.from({ length: maxKw }, (_, index) => ({
      jahr,
      kw: index + 1,
      einnahmen: '0.00',
      ausgaben: '0.00',
      saldo: '0.00',
    }));

    const weekMap = new Map(
      result.rows.map((week) => [
        Number(week.kw),
        {
          jahr,
          ...week,
        },
      ])
    );

    const mergedWeeks = alleWochen.map((week) => weekMap.get(week.kw) || week);

    return res.json({
      jahr,
      bisKw,
      weeks: mergedWeeks,
    });
  } catch (err) {
    console.error('Fehler GET /api/cashflow/jahresuebersicht:', err);
    return res.status(500).json({
      message: 'Serverfehler bei Cashflow-Jahresübersicht.',
    });
  }
});

router.get('/bab-tagesberichte', verifyToken(), requireCashflowAccess, async (req, res) => {
  const jahr = parseJahrParam(req, res);
  if (jahr === null) return;
  const bisKw = parseBisKwParam(req, res, jahr);
  if (bisKw === false) return;

  try {
    const params = [jahr];
    let weekFilter = '';
    if (bisKw !== null) {
      params.push(bisKw);
      weekFilter = `AND EXTRACT(WEEK FROM day.business_date) <= $${params.length}`;
    }
    const result = await pool.query(`SELECT day.id,TO_CHAR(day.business_date,'YYYY-MM-DD') AS business_date,
        branch.name AS branch,day.final_report->'babReport' AS bab_report
      FROM core.cash_business_days day
      JOIN public.filialen branch ON branch.id=day.branch_id
      WHERE day.status='finalized'
        AND EXTRACT(ISOYEAR FROM day.business_date)=$1
        ${weekFilter}
        AND day.final_report ? 'babReport'
      ORDER BY day.business_date DESC, ${branchOrderSql('branch.name')}`, params);
    return res.json({
      jahr,
      bisKw,
      reports:result.rows.map((row) => ({
        id:Number(row.id),
        businessDate:row.business_date,
        branch:row.branch,
        eurocontrolTargetCents:Number(row.bab_report.eurocontrolTargetCents),
        roundedCents:Number(row.bab_report.roundedCents),
        safeSkimCents:Number(row.bab_report.safeSkimCents),
        bookedCents:Number(row.bab_report.bookedCents),
      })),
    });
  } catch (error) {
    console.error('GET /api/cashflow/bab-tagesberichte Fehler:', error);
    return res.status(500).json({ message:'BaB-Tagesberichte konnten nicht geladen werden.' });
  }
});

// GET /api/cashflow/buchungen?jahr=2024
router.get('/buchungen', verifyToken(), requireCashflowAccess, async (req, res) => {
  const jahr = parseJahrParam(req, res);
  if (jahr === null) return;

  const bisKw = parseBisKwParam(req, res, jahr);
  if (bisKw === false) return;

  try {
    const params = [jahr];
    const bisKwFilter = buildBisKwFilter(bisKw, params);

    const result = await pool.query(
      `
      SELECT
        b.id,
        b.jahr,
        b.kw,
        b.datum,
        b.tag,
        b.kategorie_id,
        k.name AS kategorie,
        k.typ,
        b.betrag,
        b.quelle,
        b.quelle_zeile,
        b.erstellt_von,
        b.erstellt_am,
        b.geaendert_am,
        b.filiale,
        b.status,
        b.notiz,
        b.eintrag_typ,
        b.planbetrag,
        b.abweichung_betrag,
        b.abweichung_prozent,
        b.rechnungsnummer,
        b.rechnungsdatum,
        b.avis_nummer,
        b.zahlungsart,
        b.buchungsgruppe_id,
        b.rechnungsbetrag_brutto,
        b.skonto_prozent,
        b.skonto_genutzt,
        b.zahlungsdatum,
        b.zahlbetrag
      FROM cashflow.buchungen b
      JOIN cashflow.kategorien k
        ON k.id = b.kategorie_id
      WHERE b.jahr = $1
        AND k.aktiv = true
        ${bisKwFilter}
      ORDER BY
        b.kw DESC,
        b.datum DESC,
        k.sortierung ASC,
        b.id ASC
      `,
      params
    );

    return res.json({
      jahr,
      bisKw,
      anzahl: result.rows.length,
      buchungen: result.rows,
    });
  } catch (err) {
    console.error('Fehler GET /api/cashflow/buchungen:', err);

    return res.status(500).json({
      message: 'Serverfehler beim Laden der Cashflow-Buchungen.',
    });
  }
});

// GET /api/cashflow/kategorien?jahr=2024
router.get('/kategorien', verifyToken(), requireCashflowAccess, async (req, res) => {
  const jahr = parseJahrParam(req, res);
  if (jahr === null) return;

  const bisKw = parseBisKwParam(req, res, jahr);
  if (bisKw === false) return;

  try {
    const params = [jahr];
    const bisKwFilter = buildBisKwFilter(bisKw, params);

    const result = await pool.query(
      `
      WITH kategorien_summen AS (
        SELECT
          k.id,
          k.name AS kategorie,
          k.typ,
          k.sortierung,
          COALESCE(SUM(b.betrag), 0)::numeric(12,2) AS gesamt
        FROM cashflow.buchungen b
        JOIN cashflow.kategorien k
          ON k.id = b.kategorie_id
        WHERE b.jahr = $1
          AND k.aktiv = true
          ${bisKwFilter}
        GROUP BY
          k.id,
          k.name,
          k.typ,
          k.sortierung
      ),
      typ_summen AS (
        SELECT
          typ,
          COALESCE(SUM(gesamt), 0)::numeric(12,2) AS typ_gesamt
        FROM kategorien_summen
        GROUP BY typ
      )
      SELECT
        ks.id,
        ks.kategorie,
        ks.typ,
        ks.gesamt,
        CASE
          WHEN ts.typ_gesamt = 0 THEN 0::numeric(8,2)
          ELSE ROUND((ks.gesamt / ts.typ_gesamt) * 100, 2)::numeric(8,2)
        END AS anteil_prozent
      FROM kategorien_summen ks
      JOIN typ_summen ts
        ON ts.typ = ks.typ
      ORDER BY
        ks.sortierung,
        ks.id
      `,
      params
    );

    return res.json({
      jahr,
      bisKw,
      kategorien: result.rows,
    });
  } catch (err) {
    console.error('Fehler GET /api/cashflow/kategorien:', err);
    return res.status(500).json({
      message: 'Serverfehler bei Cashflow-Kategorienauswertung.',
    });
  }
});

// GET /api/cashflow/kpis?jahr=2024
router.get('/kpis', verifyToken(), requireCashflowAccess, async (req, res) => {
  const jahr = parseJahrParam(req, res);
  if (jahr === null) return;

  const bisKw = parseBisKwParam(req, res, jahr);
  if (bisKw === false) return;

  try {
    const params = [jahr];
    const bisKwFilter = buildBisKwFilter(bisKw, params);

    const result = await pool.query(
      `
      WITH wochen AS (
        SELECT
          b.kw,
          COALESCE(SUM(CASE WHEN k.typ = 'Einnahme' THEN b.betrag ELSE 0 END), 0)::numeric(12,2) AS einnahmen,
          COALESCE(SUM(CASE WHEN k.typ = 'Ausgabe' THEN b.betrag ELSE 0 END), 0)::numeric(12,2) AS ausgaben,
          COALESCE(SUM(
            CASE
              WHEN k.typ = 'Einnahme' THEN b.betrag
              WHEN k.typ = 'Ausgabe' THEN -b.betrag
              ELSE 0
            END
          ), 0)::numeric(12,2) AS saldo
        FROM cashflow.buchungen b
        JOIN cashflow.kategorien k
          ON k.id = b.kategorie_id
        WHERE b.jahr = $1
          AND k.aktiv = true
          ${bisKwFilter}
        GROUP BY b.kw
      ),
      aggregate AS (
        SELECT
          COALESCE(SUM(einnahmen), 0)::numeric(12,2) AS einnahmen,
          COALESCE(SUM(ausgaben), 0)::numeric(12,2) AS ausgaben,
          COALESCE(SUM(saldo), 0)::numeric(12,2) AS saldo,
          COALESCE(AVG(saldo), 0)::numeric(12,2) AS durchschnitt_saldo,
          COUNT(*)::int AS anzahl_wochen
        FROM wochen
      ),
      beste AS (
        SELECT
          kw AS beste_kw,
          saldo AS bester_saldo
        FROM wochen
        ORDER BY saldo DESC, kw ASC
        LIMIT 1
      ),
      schlechteste AS (
        SELECT
          kw AS schlechteste_kw,
          saldo AS schlechtester_saldo
        FROM wochen
        ORDER BY saldo ASC, kw ASC
        LIMIT 1
      )
      SELECT
        a.einnahmen,
        a.ausgaben,
        a.saldo,
        b.beste_kw,
        b.bester_saldo,
        s.schlechteste_kw,
        s.schlechtester_saldo,
        a.durchschnitt_saldo,
        a.anzahl_wochen
      FROM aggregate a
      LEFT JOIN beste b ON true
      LEFT JOIN schlechteste s ON true
      `,
      params
    );

    const row = result.rows?.[0] || {};

    return res.json({
      jahr,
      bisKw,
      kpis: {
        einnahmen: row.einnahmen || '0.00',
        ausgaben: row.ausgaben || '0.00',
        saldo: row.saldo || '0.00',
        beste_kw: row.beste_kw || null,
        bester_saldo: row.bester_saldo || null,
        schlechteste_kw: row.schlechteste_kw || null,
        schlechtester_saldo: row.schlechtester_saldo || null,
        durchschnitt_saldo: row.durchschnitt_saldo || '0.00',
        anzahl_wochen: row.anzahl_wochen || 0,
      },
    });
  } catch (err) {
    console.error('Fehler GET /api/cashflow/kpis:', err);
    return res.status(500).json({
      message: 'Serverfehler bei Cashflow-KPI-Auswertung.',
    });
  }
});

module.exports = router;
