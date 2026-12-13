/*
 * Narada dashboard. Plain JavaScript without a build step.
 *
 * Every value from the API is inserted with textContent, text nodes, or
 * form control values; never parsed as markup. The admin key lives only in
 * sessionStorage and is sent as a bearer token to the same origin.
 */
'use strict';

(function () {
  const KEY_STORAGE = 'narada.adminKey';
  const API = '/admin/v1';
  const ROUTES = ['chat_completions', 'messages', 'embeddings', 'responses'];
  const PROVIDERS = ['openai', 'anthropic'];
  const PERIODS = ['daily', 'monthly', 'total'];
  const GROUPS = ['organization', 'team', 'key', 'provider', 'model', 'day'];
  const GROUP_COLUMNS = {
    organization: [['organization', 'Organization']],
    team: [['organization', 'Organization'], ['team', 'Team']],
    key: [['key_id', 'Key']],
    provider: [['provider', 'Provider']],
    model: [['model', 'Model']],
    day: [['day', 'Day']]
  };
  const COUNTERS = [
    ['requests', 'Requests'],
    ['attempts', 'Attempts'],
    ['input_tokens', 'Input tokens'],
    ['output_tokens', 'Output tokens'],
    ['cache_read_tokens', 'Cache read tokens'],
    ['cache_write_tokens', 'Cache write tokens'],
    ['cost_usd', 'Cost (USD)'],
    ['unpriced_attempts', 'Unpriced attempts']
  ];
  const LIMIT_INTEGERS = [
    ['requests_per_minute', 'Requests per minute'],
    ['tokens_per_minute', 'Tokens per minute'],
    ['max_concurrent_requests', 'Max concurrent requests'],
    ['token_quota', 'Token quota']
  ];
  const STORAGE_MESSAGE =
    'Storage is not configured, so management views are unavailable. ' +
    'Set storage.sqlite_path to manage tenants, aliases, and pricing here.';

  const state = { key: null, role: 'admin', storage: true, render: 0, audit: null };

  function isReadOnly() {
    return state.role === 'read_only';
  }

  /* ---- DOM helpers ---- */

  function $(id) {
    return document.getElementById(id);
  }

  function append(node, children) {
    if (children === undefined || children === null) return;
    if (!Array.isArray(children)) children = [children];
    for (const child of children) {
      if (child === undefined || child === null || child === false) continue;
      if (child instanceof Node) node.appendChild(child);
      else node.appendChild(document.createTextNode(String(child)));
    }
  }

  /* Creates an element. Properties are assigned; names with a dash are
     attributes; "text" sets textContent; "on*" adds listeners. */
  function h(tag, props, children) {
    const node = document.createElement(tag);
    for (const [name, value] of Object.entries(props || {})) {
      if (value === undefined || value === null || value === false) continue;
      if (name === 'text') node.textContent = String(value);
      else if (name === 'class') node.className = value;
      else if (name.startsWith('on')) node.addEventListener(name.slice(2), value);
      else if (name.includes('-') || name === 'role') node.setAttribute(name, value === true ? '' : String(value));
      else node[name] = value;
    }
    append(node, children);
    return node;
  }

  function fragment(children) {
    const node = document.createDocumentFragment();
    append(node, children);
    return node;
  }

  let fieldId = 0;

  /* A labelled form control. */
  function field(label, control, hint) {
    control.id = control.id || 'f' + (++fieldId);
    return h('div', { class: 'field' }, [
      h('label', { htmlFor: control.id, text: label }),
      control,
      hint ? h('span', { class: 'hint', text: hint }) : null
    ]);
  }

  function checkbox(label, checked, value) {
    const input = h('input', { type: 'checkbox', checked: Boolean(checked), value: value || '' });
    input.id = 'f' + (++fieldId);
    return { input, node: h('div', { class: 'check' }, [input, h('label', { htmlFor: input.id, text: label })]) };
  }

  function textInput(value, props) {
    return h('input', Object.assign({ type: 'text', value: value === null || value === undefined ? '' : String(value), spellcheck: false }, props || {}));
  }

  function select(options, value) {
    const node = h('select');
    for (const option of options) {
      const [optionValue, label] = Array.isArray(option) ? option : [option, option];
      node.appendChild(h('option', { value: optionValue, text: label, selected: optionValue === value }));
    }
    return node;
  }

  function button(label, onclick, kind) {
    const readOnlyBlocked = isReadOnly() && kind === 'danger';
    return h('button', {
      type: 'button',
      class: kind || '',
      text: label,
      disabled: readOnlyBlocked,
      title: readOnlyBlocked ? 'Read-only admin key' : null,
      onclick: readOnlyBlocked ? null : onclick
    });
  }

  function display(value) {
    if (value === undefined || value === null || value === '') return '-';
    if (Array.isArray(value)) return value.length ? value.join(', ') : '-';
    if (typeof value === 'object') return JSON.stringify(value);
    return String(value);
  }

  function limitsText(limits) {
    if (!limits) return '-';
    const parts = Object.entries(limits)
      .filter(([, value]) => value !== null && value !== undefined)
      .map(([name, value]) => name + ' ' + value);
    return parts.length ? parts.join(', ') : '-';
  }

  /* A table. Columns are [label, cell(row), numeric]. */
  function table(columns, rows, empty) {
    if (!rows.length) return h('p', { class: 'muted', text: empty || 'Nothing to show.' });
    const head = h('tr', null, columns.map(([label, , numeric]) =>
      h('th', { scope: 'col', class: numeric ? 'num' : '', text: label })));
    const body = rows.map((row) => h('tr', null, columns.map(([, cell, numeric]) => {
      const value = cell(row);
      return h('td', { class: numeric ? 'num' : '' }, value instanceof Node ? value : display(value));
    })));
    return h('div', { class: 'table-wrap' }, h('table', null, [h('thead', null, head), h('tbody', null, body)]));
  }

  function cards(items) {
    return h('dl', { class: 'cards' }, items.map(([label, value]) =>
      h('div', { class: 'card' }, [h('dt', { text: label }), h('dd', { text: display(value) })])));
  }

  function link(parts) {
    return '#' + parts.map(encodeURIComponent).join('/');
  }

  function crumbs(items) {
    const node = h('p', { class: 'crumbs' });
    items.forEach(([label, parts], index) => {
      if (index) append(node, ' / ');
      append(node, parts ? h('a', { href: link(parts), text: label }) : label);
    });
    return node;
  }

  function uptime(seconds) {
    if (typeof seconds !== 'number' || !isFinite(seconds)) return '-';
    let rest = Math.floor(seconds);
    const days = Math.floor(rest / 86400);
    rest %= 86400;
    const hours = Math.floor(rest / 3600);
    rest %= 3600;
    const minutes = Math.floor(rest / 60);
    const parts = [];
    if (days) parts.push(days + 'd');
    if (days || hours) parts.push(hours + 'h');
    parts.push(minutes + 'm', (rest % 60) + 's');
    return parts.join(' ');
  }

  /* ---- Messages ---- */

  function say(text, kind) {
    const node = $('message');
    node.className = text ? kind || '' : '';
    node.textContent = text || '';
  }

  class InputError extends Error {}

  class ApiError extends Error {
    constructor(status, code, message) {
      super(message);
      this.status = status;
      this.code = code;
    }
  }

  function report(error) {
    if (error instanceof ApiError && (error.status === 401 || error.code === 'storage_disabled')) return;
    say(error && error.message ? error.message : 'Unexpected error', 'error');
  }

  /* Runs an action from a button or form, disabling the button meanwhile. */
  async function act(control, action) {
    if (control) control.disabled = true;
    try {
      await action();
    } catch (error) {
      report(error);
    } finally {
      if (control) control.disabled = false;
    }
  }

  /* ---- API ---- */

  async function api(method, path, body) {
    const init = {
      method,
      headers: { authorization: 'Bearer ' + state.key },
      cache: 'no-store',
      credentials: 'omit',
      redirect: 'error'
    };
    if (body !== undefined) {
      init.headers['content-type'] = 'application/json';
      init.body = JSON.stringify(body);
    }
    let response;
    try {
      response = await fetch(API + path, init);
    } catch (error) {
      throw new ApiError(0, 'network', 'Cannot reach Narada; check the admin listener.');
    }
    if (response.status === 204) return null;
    let data = null;
    try {
      data = await response.json();
    } catch (error) {
      data = null;
    }
    if (!response.ok) {
      const detail = data && data.error ? data.error : {};
      const error = new ApiError(response.status, detail.code || '',
        detail.message || 'Request failed with status ' + response.status);
      if (response.status === 401) signOut('The admin key was rejected. Sign in again.');
      else if (error.code === 'storage_disabled') storageDisabled();
      throw error;
    }
    return data;
  }

  function segment(value) {
    return '/' + encodeURIComponent(value);
  }

  /* ---- Session ---- */

  function readKey() {
    try {
      return sessionStorage.getItem(KEY_STORAGE);
    } catch (error) {
      return null;
    }
  }

  function writeKey(key) {
    try {
      if (key) sessionStorage.setItem(KEY_STORAGE, key);
      else sessionStorage.removeItem(KEY_STORAGE);
    } catch (error) {
      /* Without sessionStorage the key lasts until the page is closed. */
    }
  }

  function showLogin() {
    $('nav').hidden = true;
    $('role-badge').hidden = true;
    $('sign-out').hidden = true;
    $('view').hidden = true;
    $('view').replaceChildren();
    $('login').hidden = false;
    $('login-key').focus();
  }

  function signOut(message) {
    state.key = null;
    state.role = 'admin';
    state.render += 1;
    state.audit = null;
    writeKey(null);
    say(message || '', message ? 'error' : '');
    showLogin();
  }

  function applyRole() {
    $('role-badge').hidden = !state.key || !isReadOnly();
  }

  function applyStorage() {
    for (const node of document.querySelectorAll('#nav [data-storage]')) node.hidden = !state.storage;
  }

  function storageDisabled() {
    state.storage = false;
    applyStorage();
    say(STORAGE_MESSAGE, 'warning');
    if (currentView() !== 'overview') location.hash = '#overview';
  }

  async function start() {
    $('login').hidden = true;
    $('nav').hidden = false;
    $('sign-out').hidden = false;
    $('view').hidden = false;
    try {
      const status = await api('GET', '/status');
      state.role = status.role === 'read_only' ? 'read_only' : 'admin';
      state.storage = status.storage !== false;
      applyRole();
      applyStorage();
    } catch (error) {
      if (error instanceof ApiError && error.status === 401) return;
    }
    await render();
  }

  /* ---- Routing ---- */

  function hashParts() {
    return location.hash.replace(/^#/, '').split('/').filter(Boolean).map((part) => {
      try {
        return decodeURIComponent(part);
      } catch (error) {
        return part;
      }
    });
  }

  function currentView() {
    const name = hashParts()[0] || 'overview';
    return Object.prototype.hasOwnProperty.call(VIEWS, name) ? name : 'overview';
  }

  async function render() {
    if (!state.key) {
      showLogin();
      return;
    }
    let name = currentView();
    if (!state.storage) name = 'overview';
    for (const node of document.querySelectorAll('#nav a')) {
      if (node.dataset.view === name) node.setAttribute('aria-current', 'page');
      else node.removeAttribute('aria-current');
    }
    const token = ++state.render;
    const view = $('view');
    if (!view.firstChild) view.appendChild(h('p', { class: 'muted', text: 'Loading...' }));
    try {
      const content = await VIEWS[name](hashParts().slice(1));
      if (token === state.render) view.replaceChildren(content);
    } catch (error) {
      if (token === state.render) {
        view.replaceChildren();
        report(error);
      }
    }
  }

  /* ---- Overview ---- */

  async function overview() {
    const status = await api('GET', '/status');
    state.role = status.role === 'read_only' ? 'read_only' : 'admin';
    state.storage = status.storage !== false;
    applyRole();
    applyStorage();
    const catalog = status.catalog || {};
    const content = fragment([
      h('h2', { text: 'Overview' }),
      cards([
        ['Version', status.version],
        ['Role', isReadOnly() ? 'Read-only' : 'Admin'],
        ['Uptime', uptime(status.uptime_seconds)],
        ['Storage', status.storage ? 'Configured' : 'Not configured'],
        ['Providers', Array.isArray(status.providers) && status.providers.length ? status.providers.join(', ') : 'None enabled']
      ]),
      h('h3', { text: 'Catalog' }),
      cards([
        ['Organizations', catalog.organizations],
        ['Teams', catalog.teams],
        ['Keys', catalog.keys],
        ['Model aliases', catalog.models],
        ['Price entries', catalog.pricing]
      ])
    ]);
    if (!state.storage) {
      content.appendChild(h('p', { class: 'notice warning', text: STORAGE_MESSAGE }));
      return content;
    }
    content.appendChild(h('h3', { text: 'Usage this month (UTC) by organization' }));
    try {
      content.appendChild(usageTable(await api('GET', '/usage?group_by=organization')));
    } catch (error) {
      if (!(error instanceof ApiError && error.status === 401)) {
        content.appendChild(h('p', { class: 'notice error', text: error.message }));
      } else {
        throw error;
      }
    }
    return content;
  }

  /* ---- Usage ---- */

  function usageTable(data) {
    const columns = (GROUP_COLUMNS[data.group_by] || []).map(([name, label]) => [label, (row) => row[name]]);
    for (const [name, label] of COUNTERS) columns.push([label, (row) => row[name], true]);
    return fragment([
      h('p', { class: 'muted', text: 'From ' + display(data.from) + ' to ' + display(data.to) + ' (exclusive).' }),
      data.truncated ? h('p', { class: 'notice warning', text: 'More groups matched than shown; narrow the range or filters.' }) : null,
      table(columns, data.rows || [], 'No usage in this range.')
    ]);
  }

  const usageQuery = { from: '', to: '', group_by: 'organization', organization: '', team: '', key_id: '' };

  async function usage() {
    const from = h('input', { type: 'date', value: usageQuery.from });
    const to = h('input', { type: 'date', value: usageQuery.to });
    const group = select(GROUPS, usageQuery.group_by);
    const organization = textInput(usageQuery.organization);
    const team = textInput(usageQuery.team);
    const key = textInput(usageQuery.key_id);
    const results = h('div');
    const submit = h('button', { type: 'submit', class: 'primary', text: 'Show usage' });

    async function load() {
      Object.assign(usageQuery, {
        from: from.value, to: to.value, group_by: group.value,
        organization: organization.value.trim(), team: team.value.trim(), key_id: key.value.trim()
      });
      const params = new URLSearchParams();
      if (usageQuery.from) params.set('from', usageQuery.from + 'T00:00:00Z');
      if (usageQuery.to) params.set('to', usageQuery.to + 'T00:00:00Z');
      params.set('group_by', usageQuery.group_by);
      for (const name of ['organization', 'team', 'key_id']) {
        if (usageQuery[name]) params.set(name, usageQuery[name]);
      }
      results.replaceChildren(usageTable(await api('GET', '/usage?' + params.toString())));
    }

    const form = h('form', {
      class: 'panel',
      onsubmit: (event) => {
        event.preventDefault();
        say('');
        act(submit, load);
      }
    }, [
      h('div', { class: 'fields' }, [
        field('From (UTC date)', from, 'Empty: start of this month'),
        field('To (UTC date, exclusive)', to, 'Empty: start of next month'),
        field('Group by', group),
        field('Organization', organization),
        field('Team', team),
        field('Key id', key)
      ]),
      h('div', { class: 'actions' }, submit)
    ]);
    await load();
    return fragment([h('h2', { text: 'Usage' }), form, results]);
  }

  /* ---- Organizations, teams, and keys ---- */

  /* Form controls for routes, models, limits, and for keys their expiry and
     state. read() returns the body: on create, set fields only; on edit,
     every field, with null clearing it. */
  function levelForm(entity, options) {
    const nodes = [];
    let id = null;
    let sha256 = null;
    if (!entity) {
      id = textInput('', { required: true, autocomplete: 'off' });
      nodes.push(field('Id', id, options.idHint));
    }
    let expires = null;
    let disabled = null;
    if (options.key) {
      if (!entity) {
        sha256 = textInput('', { autocomplete: 'off' });
        nodes.push(field('SHA-256 (optional)', sha256, 'Empty: Narada generates a key and shows it once'));
      }
      expires = textInput(entity ? entity.expires_at : '', { placeholder: '2027-03-01T00:00:00Z' });
      nodes.push(field('Expires at (RFC 3339)', expires, 'Empty: never expires'));
      disabled = checkbox('Disabled', entity && entity.disabled);
      nodes.push(disabled.node);
    }
    const routes = ROUTES.map((route) =>
      checkbox(route, entity && Array.isArray(entity.routes) && entity.routes.includes(route), route));
    const models = h('textarea', {
      value: entity && Array.isArray(entity.models) ? entity.models.join('\n') : '',
      spellcheck: false,
      rows: 2
    });
    const limits = entity && entity.limits ? entity.limits : {};
    const integerInputs = LIMIT_INTEGERS.map(([name, label]) =>
      [name, label, textInput(limits[name], { inputMode: 'numeric' })]);
    const budget = textInput(limits.budget_usd, { placeholder: '25.00' });
    const budgetPeriod = select([['', '(default monthly)']].concat(PERIODS), limits.budget_period || '');
    const quotaPeriod = select([['', '(default monthly)']].concat(PERIODS), limits.token_quota_period || '');

    const node = fragment([
      h('div', { class: 'fields' }, nodes),
      h('fieldset', null, [
        h('legend', { text: 'Allowed routes' }),
        h('div', { class: 'fields' }, routes.map((route) => route.node)),
        h('p', { class: 'hint', text: 'None checked: no route restriction at this level.' })
      ]),
      h('fieldset', null, [
        h('legend', { text: 'Allowed models' }),
        field('Patterns, one per line or comma-separated', models, 'Exact names or prefixes ending in *. Empty: no restriction.')
      ]),
      h('fieldset', null, [
        h('legend', { text: 'Limits' }),
        h('div', { class: 'fields' }, integerInputs.map(([, label, input]) => field(label, input))
          .concat([
            field('Budget (USD)', budget),
            field('Budget period', budgetPeriod),
            field('Token quota period', quotaPeriod)
          ])),
        h('p', { class: 'hint', text: 'Empty fields are unlimited.' })
      ])
    ]);

    function read() {
      const body = {};
      if (id) {
        if (!id.value.trim()) throw new InputError('Id is required.');
        body.id = id.value.trim();
      }
      if (sha256 && sha256.value.trim()) body.sha256 = sha256.value.trim();
      if (expires) {
        const value = expires.value.trim();
        if (value || entity) body.expires_at = value || null;
      }
      if (disabled && (entity || disabled.input.checked)) body.disabled = disabled.input.checked;
      const chosen = routes.filter((route) => route.input.checked).map((route) => route.input.value);
      if (chosen.length || entity) body.routes = chosen.length ? chosen : null;
      const patterns = models.value.split(/[\s,]+/).filter(Boolean);
      if (patterns.length || entity) body.models = patterns.length ? patterns : null;
      const limitBody = {};
      for (const [name, label, input] of integerInputs) {
        const value = input.value.trim();
        if (!value) continue;
        if (!/^\d+$/.test(value)) throw new InputError(label + ' must be a whole number.');
        limitBody[name] = Number(value);
      }
      if (budget.value.trim()) limitBody.budget_usd = budget.value.trim();
      if (limitBody.budget_usd && budgetPeriod.value) limitBody.budget_period = budgetPeriod.value;
      if (limitBody.token_quota !== undefined && quotaPeriod.value) limitBody.token_quota_period = quotaPeriod.value;
      const hasLimits = Object.keys(limitBody).length > 0;
      if (hasLimits || entity) body.limits = hasLimits ? limitBody : null;
      return body;
    }

    return { node, read };
  }

  /* A form panel that submits body() through send(). */
  function formPanel(title, controls, label, send) {
    const readOnly = isReadOnly();
    const submit = h('button', {
      type: 'submit',
      class: 'primary',
      text: label,
      disabled: readOnly,
      title: readOnly ? 'Read-only admin key' : null
    });
    return h('form', {
      class: 'panel',
      onsubmit: (event) => {
        event.preventDefault();
        if (isReadOnly()) return;
        say('');
        act(submit, () => send(controls.read()));
      }
    }, [
      h('h3', { text: title }),
      readOnly ? h('p', { class: 'hint', text: 'Read-only admin key: write actions are disabled.' }) : null,
      controls.node,
      h('div', { class: 'actions' }, submit)
    ]);
  }

  function confirmDelete(what) {
    return window.confirm('Delete ' + what + '? This cannot be undone.');
  }

  async function organizations(parts) {
    if (parts.length >= 3 && parts[1] === 'teams') return team(parts[0], parts[2]);
    if (parts.length >= 1) return organization(parts[0]);
    const data = await api('GET', '/organizations');
    const list = table([
      ['Id', (row) => h('a', { href: link(['organizations', row.id]), text: row.id })],
      ['Routes', (row) => row.routes],
      ['Models', (row) => row.models],
      ['Limits', (row) => limitsText(row.limits)],
      ['Updated', (row) => row.updated_at]
    ], data.organizations || [], 'No organizations yet.');
    const create = formPanel('Create organization',
      levelForm(null, { idHint: 'a-z, 0-9, - and _; 1-64 characters' }), 'Create',
      async (body) => {
        await api('POST', '/organizations', body);
        say('Organization ' + body.id + ' created.', 'ok');
        await render();
      });
    return fragment([h('h2', { text: 'Organizations' }), list, create]);
  }

  async function organization(id) {
    const [entity, teams] = await Promise.all([
      api('GET', '/organizations' + segment(id)),
      api('GET', '/organizations' + segment(id) + '/teams')
    ]);
    const list = table([
      ['Id', (row) => h('a', { href: link(['organizations', id, 'teams', row.id]), text: row.id })],
      ['Routes', (row) => row.routes],
      ['Models', (row) => row.models],
      ['Limits', (row) => limitsText(row.limits)],
      ['Updated', (row) => row.updated_at]
    ], teams.teams || [], 'No teams yet.');
    const createTeam = formPanel('Create team',
      levelForm(null, { idHint: 'a-z, 0-9, - and _; 1-64 characters' }), 'Create',
      async (body) => {
        await api('POST', '/organizations' + segment(id) + '/teams', body);
        say('Team ' + body.id + ' created.', 'ok');
        await render();
      });
    const edit = formPanel('Edit organization', levelForm(entity, {}), 'Save', async (body) => {
      await api('PATCH', '/organizations' + segment(id), body);
      say('Organization ' + id + ' saved.', 'ok');
      await render();
    });
    const remove = button('Delete organization', (event) => {
      if (!confirmDelete('organization ' + id)) return;
      act(event.currentTarget, async () => {
        await api('DELETE', '/organizations' + segment(id));
        say('Organization ' + id + ' deleted.', 'ok');
        location.hash = '#organizations';
      });
    }, 'danger');
    return fragment([
      crumbs([['Organizations', ['organizations']], [id]]),
      h('h2', { text: 'Organization ' + id }),
      h('h3', { text: 'Teams' }), list, createTeam, edit,
      h('div', { class: 'actions' }, remove),
      h('p', { class: 'hint', text: 'An organization can be deleted only when it has no teams.' })
    ]);
  }

  function secretBox(key, id) {
    const input = textInput(key, { readOnly: true, 'aria-label': 'Generated key' });
    const copyButton = button('Copy', async () => {
      try {
        await navigator.clipboard.writeText(input.value);
        copyButton.textContent = 'Copied';
      } catch (error) {
        input.focus();
        input.select();
        copyButton.textContent = document.execCommand('copy') ? 'Copied' : 'Select and copy manually';
      }
    });
    const box = h('div', { class: 'secret warning', role: 'alert' }, [
      h('h3', { text: 'New key for ' + id }),
      h('p', { text: 'Copy this key now. It is shown only once: Narada stores only its hash and cannot show it again.' }),
      input,
      h('div', { class: 'actions' }, [
        copyButton,
        button('I have stored it', () => {
          input.value = '';
          box.remove();
        })
      ])
    ]);
    return box;
  }

  async function team(organizationId, id) {
    const base = '/organizations' + segment(organizationId) + '/teams' + segment(id);
    const [entity, keys] = await Promise.all([api('GET', base), api('GET', base + '/keys')]);
    const editor = h('div');

    function editKey(key) {
      editor.replaceChildren(formPanel('Edit key ' + key.id, levelForm(key, { key: true }), 'Save', async (body) => {
        await api('PATCH', '/keys' + segment(key.id), body);
        say('Key ' + key.id + ' saved.', 'ok');
        await render();
      }));
      editor.scrollIntoView({ block: 'nearest' });
    }

    const list = table([
      ['Id', (row) => h('code', { text: row.id })],
      ['SHA-256 prefix', (row) => h('code', { text: row.sha256_prefix })],
      ['State', (row) => h('span', { class: row.disabled ? 'badge off' : 'badge', text: row.disabled ? 'disabled' : 'enabled' })],
      ['Expires', (row) => row.expires_at],
      ['Routes', (row) => row.routes],
      ['Models', (row) => row.models],
      ['Limits', (row) => limitsText(row.limits)],
      ['Actions', (row) => h('div', { class: 'actions' }, [
        button('Edit', () => editKey(row)),
        button(row.disabled ? 'Enable' : 'Disable', (event) => act(event.currentTarget, async () => {
          await api('PATCH', '/keys' + segment(row.id), { disabled: !row.disabled });
          say('Key ' + row.id + (row.disabled ? ' enabled.' : ' disabled.'), 'ok');
          await render();
        })),
        button('Delete', (event) => {
          if (!confirmDelete('key ' + row.id)) return;
          act(event.currentTarget, async () => {
            await api('DELETE', '/keys' + segment(row.id));
            say('Key ' + row.id + ' deleted.', 'ok');
            await render();
          });
        }, 'danger')
      ])]
    ], keys.keys || [], 'No keys yet.');

    const createKey = formPanel('Create key',
      levelForm(null, { key: true, idHint: 'a-z, 0-9, -, _ and .; 1-128 characters' }), 'Create',
      async (body) => {
        const created = await api('POST', base + '/keys', body);
        say('Key ' + created.id + ' created.', 'ok');
        await render();
        if (created.key) $('view').prepend(secretBox(created.key, created.id));
      });
    const edit = formPanel('Edit team', levelForm(entity, {}), 'Save', async (body) => {
      await api('PATCH', base, body);
      say('Team ' + id + ' saved.', 'ok');
      await render();
    });
    const remove = button('Delete team', (event) => {
      if (!confirmDelete('team ' + id)) return;
      act(event.currentTarget, async () => {
        await api('DELETE', base);
        say('Team ' + id + ' deleted.', 'ok');
        location.hash = link(['organizations', organizationId]);
      });
    }, 'danger');
    return fragment([
      crumbs([['Organizations', ['organizations']], [organizationId, ['organizations', organizationId]], [id]]),
      h('h2', { text: 'Team ' + organizationId + ' / ' + id }),
      h('h3', { text: 'Keys' }), list, editor, createKey, edit,
      h('div', { class: 'actions' }, remove),
      h('p', { class: 'hint', text: 'A team can be deleted only when it has no keys.' })
    ]);
  }

  /* ---- Model aliases ---- */

  /* A routing rule as plain text: its conditions and required tags. */
  function describeRule(rule) {
    const when = rule.when || {};
    const parts = [];
    for (const [field, label] of [['organization', 'organization'], ['team', 'team'], ['key_id', 'key']]) {
      if (Array.isArray(when[field])) parts.push(label + ' in ' + when[field].join(', '));
    }
    if (when.header) parts.push(when.header.name + ' in ' + (when.header.values || []).join(', '));
    return (parts.length ? parts.join(' and ') : 'always') + ' \u2192 tags ' +
      (rule.require_tags || []).join(', ');
  }

  async function models() {
    const data = await api('GET', '/models');
    const editorSlot = h('div');

    function deploymentRow(deployment, rows) {
      const currentProvider = deployment.provider || 'openai';
      const providerOptions = PROVIDERS.includes(currentProvider)
        ? PROVIDERS
        : PROVIDERS.concat([currentProvider]);
      const provider = select(providerOptions, currentProvider);
      const model = textInput(deployment.model, { required: true });
      const priority = textInput(deployment.priority === undefined ? 0 : deployment.priority, { inputMode: 'numeric' });
      const weight = textInput(deployment.weight === undefined ? 1 : deployment.weight, { inputMode: 'numeric' });
      const row = h('div', { class: 'fields' });
      /* Tags are shown and kept, not edited here. */
      const tags = Array.isArray(deployment.tags) ? deployment.tags : [];
      const entry = { provider, model, priority, weight, tags, row };
      append(row, [
        field('Provider', provider), field('Model', model),
        field('Priority', priority), field('Weight', weight),
        h('div', { class: 'actions' }, button('Remove', () => {
          rows.splice(rows.indexOf(entry), 1);
          row.remove();
        }))
      ]);
      return entry;
    }

    function editor(alias) {
      const name = textInput(alias ? alias.name : '', { required: true, readOnly: Boolean(alias) });
      const rows = [];
      const list = h('div');
      function add(deployment) {
        const entry = deploymentRow(deployment, rows);
        rows.push(entry);
        list.appendChild(entry.row);
      }
      for (const deployment of alias ? alias.deployments : [{}]) add(deployment);
      const controls = {
        node: fragment([
          h('div', { class: 'fields' }, field('Alias name', name)),
          h('fieldset', null, [
            h('legend', { text: 'Deployments' }), list,
            h('div', { class: 'actions' }, button('Add deployment', () => add({})))
          ])
        ]),
        read() {
          if (!name.value.trim()) throw new InputError('Alias name is required.');
          const deployments = rows.map((entry) => {
            for (const [label, input] of [['Priority', entry.priority], ['Weight', entry.weight]]) {
              if (!/^-?\d+$/.test(input.value.trim())) throw new InputError(label + ' must be a whole number.');
            }
            const deployment = {
              provider: entry.provider.value,
              model: entry.model.value.trim(),
              priority: Number(entry.priority.value.trim()),
              weight: Number(entry.weight.value.trim())
            };
            if (entry.tags.length) deployment.tags = entry.tags;
            return deployment;
          });
          return { name: name.value.trim(), deployments };
        }
      };
      return formPanel(alias ? 'Edit alias ' + alias.name : 'Create or replace alias', controls, 'Save',
        async (body) => {
          /* The strategy and rules are managed through the API and kept. */
          const update = { deployments: body.deployments };
          if (alias && alias.strategy) update.strategy = alias.strategy;
          if (alias && Array.isArray(alias.rules)) update.rules = alias.rules;
          await api('PUT', '/models' + segment(body.name), update);
          say('Alias ' + body.name + ' saved.', 'ok');
          await render();
        });
    }

    const list = table([
      ['Name', (row) => h('code', { text: row.name })],
      ['Deployments', (row) => h('ul', null, (row.deployments || []).map((deployment) =>
        h('li', { text: deployment.provider + ' / ' + deployment.model +
          ' (priority ' + deployment.priority + ', weight ' + deployment.weight +
          (deployment.tags && deployment.tags.length ? ', tags ' + deployment.tags.join(', ') : '') +
          ')' })))],
      ['Strategy', (row) => row.strategy || 'priority'],
      ['Rules', (row) => (row.rules && row.rules.length)
        ? h('ol', null, row.rules.map((rule) => h('li', { text: describeRule(rule) })))
        : 'None'],
      ['Updated', (row) => row.updated_at],
      ['Actions', (row) => h('div', { class: 'actions' }, [
        button('Edit', () => {
          editorSlot.replaceChildren(editor(row));
          editorSlot.scrollIntoView({ block: 'nearest' });
        }),
        button('Delete', (event) => {
          if (!confirmDelete('alias ' + row.name)) return;
          act(event.currentTarget, async () => {
            await api('DELETE', '/models' + segment(row.name));
            say('Alias ' + row.name + ' deleted.', 'ok');
            await render();
          });
        }, 'danger')
      ])]
    ], data.models || [], 'No model aliases yet.');
    editorSlot.appendChild(editor(null));
    return fragment([
      h('h2', { text: 'Model aliases' }), list, editorSlot,
      h('p', { class: 'hint', text: 'An alias is accepted only when its providers are enabled.' })
    ]);
  }

  /* ---- Pricing ---- */

  async function pricing() {
    const data = await api('GET', '/pricing');
    const list = table([
      ['Id', (row) => row.id, true],
      ['Provider', (row) => row.provider],
      ['Model', (row) => h('code', { text: row.model })],
      ['Effective from', (row) => row.effective_from],
      ['Input / 1M', (row) => row.input_per_million, true],
      ['Output / 1M', (row) => row.output_per_million, true],
      ['Cache read / 1M', (row) => row.cache_read_per_million, true],
      ['Cache write / 1M', (row) => row.cache_write_per_million, true],
      ['Actions', (row) => button('Delete', (event) => {
        if (!confirmDelete('price entry ' + row.id)) return;
        act(event.currentTarget, async () => {
          await api('DELETE', '/pricing' + segment(String(row.id)));
          say('Price entry ' + row.id + ' deleted.', 'ok');
          await render();
        });
      }, 'danger')]
    ], data.pricing || [], 'No price entries yet.');

    const provider = select(PROVIDERS, 'openai');
    const model = textInput('', { required: true, placeholder: 'gpt-5-mini*' });
    const effective = textInput('', { required: true, placeholder: '2026-01-01T00:00:00Z' });
    const prices = [
      ['input_per_million', 'Input USD per 1M tokens', true],
      ['output_per_million', 'Output USD per 1M tokens', true],
      ['cache_read_per_million', 'Cache read USD per 1M (optional)', false],
      ['cache_write_per_million', 'Cache write USD per 1M (optional)', false]
    ].map(([name, label, required]) => [name, label, textInput('', { required, inputMode: 'decimal' })]);
    const controls = {
      node: h('div', { class: 'fields' }, [
        field('Provider', provider),
        field('Model', model, 'Exact, or a prefix ending in *'),
        field('Effective from (RFC 3339)', effective)
      ].concat(prices.map(([, label, input]) => field(label, input)))),
      read() {
        const body = {
          provider: provider.value,
          model: model.value.trim(),
          effective_from: effective.value.trim()
        };
        for (const [name, , input] of prices) {
          if (input.value.trim()) body[name] = input.value.trim();
        }
        return body;
      }
    };
    const create = formPanel('Add price entry', controls, 'Add', async (body) => {
      await api('POST', '/pricing', body);
      say('Price entry added.', 'ok');
      await render();
    });
    return fragment([
      h('h2', { text: 'Pricing' }), list, create,
      h('p', { class: 'hint', text: 'Entries are immutable; replace one by adding a newer effective_from.' })
    ]);
  }

  /* ---- Audit log ---- */

  async function audit() {
    if (!state.audit) state.audit = { events: [], next: undefined };
    const page = state.audit;
    const body = h('div');
    const more = h('button', { type: 'button', text: 'Load older events' });

    function draw() {
      body.replaceChildren(table([
        ['Time', (row) => row.timestamp],
        ['Actor', (row) => row.actor],
        ['Action', (row) => h('code', { text: row.action })],
        ['Target', (row) => row.target ? row.target.type + ' ' + row.target.id : '-'],
        ['Fields', (row) => h('code', { text: display(row.fields) })]
      ], page.events, 'No audit events.'));
      more.hidden = page.next === null;
    }

    async function load() {
      const params = new URLSearchParams({ limit: '100' });
      if (page.next) params.set('before', String(page.next));
      const data = await api('GET', '/audit?' + params.toString());
      page.events = page.events.concat(data.events || []);
      page.next = data.next_before === undefined ? null : data.next_before;
      draw();
    }

    more.addEventListener('click', () => act(more, load));
    const refresh = button('Refresh', () => {
      state.audit = null;
      say('');
      render();
    });
    if (page.next === undefined) await load();
    else draw();
    return fragment([
      h('h2', { text: 'Audit log' }),
      h('div', { class: 'actions' }, refresh),
      body,
      h('div', { class: 'actions' }, more)
    ]);
  }

  const VIEWS = { overview, usage, organizations, models, pricing, audit };

  /* ---- Start ---- */

  $('login-form').addEventListener('submit', (event) => {
    event.preventDefault();
    const input = $('login-key');
    const key = input.value.trim();
    input.value = '';
    if (!key) return;
    state.key = key;
    state.storage = true;
    writeKey(key);
    say('');
    applyStorage();
    start();
  });

  $('sign-out').addEventListener('click', () => {
    signOut();
    say('Signed out.', 'ok');
  });

  window.addEventListener('hashchange', () => {
    if (currentView() !== 'audit') state.audit = null;
    say('');
    render();
  });

  state.key = readKey();
  if (state.key) start();
  else showLogin();
})();
