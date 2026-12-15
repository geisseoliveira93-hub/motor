/**
 * [+ig-live-nuvem 12/11 Ezequias] Instagram LIVE via navegador invisível NA NUVEM (motor/VPS).
 *
 * Espelha a fundação do tt-browser-nuvem (Playwright headless + proxy residencial de
 * casa via escolherProxy do yt-browser-nuvem + cofre de sessão por conta), mas com uma
 * diferença essencial: o TikTok POSTA e fecha; aqui o Instagram Live precisa do navegador
 * ABERTO o tempo todo pra sustentar a transmissão. Então:
 *   - iniciarLiveIgNuvem(): abre o Live Producer, adiciona o link de venda, dá "Transmitir
 *     ao vivo" e MANTÉM o browser/context/page vivo num mapa por conta (NÃO fecha).
 *   - pararLiveIgNuvem(): encerra a live (botão) e fecha o browser daquela conta.
 *   - statusLiveIgNuvem(): diz se está no ar.
 *
 * Quem empurra o VÍDEO (ffmpeg -> rtmps da chave persistente) continua sendo o motor
 * (livExecutar / ffmpegPushRtmp). Este módulo só cuida do "dar o ao vivo" no navegador.
 *
 * Sessão: /data/ig-sessions/<conta>.json  (gravada via POST /pub/instagram/sessao-nuvem).
 * Proxy: o MESMO residencial de casa do YouTube/TikTok (OBRIGATÓRIO).
 *
 * [atualizado 10/12/2026] Navegação reescrita pra UI atual do IG (Criar -> Vídeo ao vivo ->
 * título -> Avançar -> tela de streaming) + passo "Adicionar link" (botão de venda apontando
 * pro /go/live-<conta>). Snapshots por etapa pra diagnóstico.
 */

import * as fs from 'fs';

// Reusa o MESMO proxy residencial de casa do YouTube/TikTok (failover entre aparelhos).
import { escolherProxy } from './yt-browser-nuvem';

const IG_SESS_DIR = '/data/ig-sessions';
const SNAP_DIR = '/data/media/ig-snaps'; // servido em /media/ig-snaps/
const PROXY_FILE = '/data/yt-sessions/_proxies.json';
try { fs.mkdirSync(IG_SESS_DIR, { recursive: true }); } catch { /* ok */ }
try { fs.mkdirSync(SNAP_DIR, { recursive: true }); } catch { /* ok */ }

const USER_AGENT_DEFAULT =
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';

const TIMEOUT_NAV_MS = 60_000;
const TIMEOUT_GOLIVE_MS = 120_000;

export type MotivoFalhaIG =
  | 'sem_sessao'
  | 'sessao_expirada'
  | 'sem_proxy'
  | 'checkpoint'
  | 'ui_mudou'
  | 'timeout'
  | 'ja_rodando'
  | 'outro';

export interface ResultadoLiveIG {
  ok: boolean;
  erro?: string;
  motivoFalha?: MotivoFalhaIG;
  conta?: string;
  proxyUsado?: string | null;
  snap?: string | null;
  duracaoMs?: number;
  linkAdicionado?: boolean;
}

// --- navegadores vivos por conta (NÃO fechar enquanto a live estiver no ar) ---
interface LiveVivo { browser: any; ctx: any; page: any; inicio: number; titulo: string; }
const LIVES_IG: Map<string, LiveVivo> = new Map();

function logI(msg: string, extra?: any): void { try { console.log('[ig-live-nuvem]', msg, extra ? JSON.stringify(extra) : ''); } catch { /* */ } }
function logW(msg: string, extra?: any): void { try { console.warn('[ig-live-nuvem]', msg, extra ? JSON.stringify(extra) : ''); } catch { /* */ } }

async function carregarChromium(): Promise<any> {
  const mod: any = await import('patchright').catch(() => import('playwright'));
  return mod.chromium;
}

function qtdProxiesConfigurados(): number {
  try {
    const d = JSON.parse(fs.readFileSync(PROXY_FILE, 'utf8'));
    const lista = Array.isArray(d) ? d : (d && Array.isArray(d.lista) ? d.lista : []);
    return lista.filter((p: any) => p && p.host && p.port).length;
  } catch { return 0; }
}

function lerSessao(conta: string): { storageState: any; userAgent: string } | null {
  try {
    const d = JSON.parse(fs.readFileSync(IG_SESS_DIR + '/' + conta + '.json', 'utf8'));
    if (!d || !d.storageState || typeof d.storageState !== 'object') return null;
    return { storageState: d.storageState, userAgent: d.userAgent || USER_AGENT_DEFAULT };
  } catch { return null; }
}

async function snap(page: any, nome: string): Promise<string | null> {
  try {
    const p = SNAP_DIR + '/' + nome + '-' + Date.now() + '.jpg';
    await page.screenshot({ path: p, type: 'jpeg', quality: 60 });
    return p;
  } catch { return null; }
}

export function statusLiveIgNuvem(conta: string): { vivo: boolean; inicio?: number; titulo?: string } {
  const v = LIVES_IG.get(String(conta || '').toLowerCase());
  if (!v) return { vivo: false };
  return { vivo: true, inicio: v.inicio, titulo: v.titulo };
}

export function listarLivesIgNuvem(): Array<{ conta: string; inicio: number; titulo: string }> {
  const out: Array<{ conta: string; inicio: number; titulo: string }> = [];
  for (const [conta, v] of LIVES_IG.entries()) out.push({ conta, inicio: v.inicio, titulo: v.titulo });
  return out;
}

export async function iniciarLiveIgNuvem(opts: { conta: string; titulo?: string; privacidade?: string; link?: string; onArmed?: () => (Promise<void> | void) }): Promise<ResultadoLiveIG> {
  const r = await _iniciarLiveIgNuvemCore(opts);
  // [diagnostico-autonomo] grava o resultado da ultima execucao num JSON PUBLICO (lido sem SSH):
  // https://motor.melodiaseriffs.com.br/media/ig-snaps/_ultimo-<conta>.json (traz erro, motivoFalha, snapUrl, linkAdicionado)
  try {
    const c = String(opts.conta || '').trim().toLowerCase();
    const snapUrl = r && r.snap ? ('/media/ig-snaps/' + String(r.snap).split('/').pop()) : null;
    fs.writeFileSync(SNAP_DIR + '/_ultimo-' + c + '.json', JSON.stringify({ ...r, snapUrl, quando: new Date().toISOString() }));
  } catch { /* */ }
  return r;
}

async function _iniciarLiveIgNuvemCore(opts: { conta: string; titulo?: string; privacidade?: string; link?: string; onArmed?: () => (Promise<void> | void) }): Promise<ResultadoLiveIG> {
  const start = Date.now();
  const conta = String(opts.conta || '').trim().toLowerCase();
  const titulo = String(opts.titulo || 'Ao vivo').slice(0, 125);
  if (!conta) return { ok: false, erro: 'conta_obrigatoria', motivoFalha: 'outro' };
  if (LIVES_IG.has(conta)) return { ok: false, erro: 'Já existe uma live no ar nessa conta pelo navegador da nuvem.', motivoFalha: 'ja_rodando', conta };

  const linkVenda = String(opts.link || '').trim()
    || (String(process.env.PUBLIC_BASE_URL || 'https://motor.melodiaseriffs.com.br').replace(/\/+$/, '') + '/go/live-' + conta);

  const sess = lerSessao(conta);
  if (!sess) return { ok: false, erro: 'Sessão do Instagram não salva pra essa conta. Faça o login único antes.', motivoFalha: 'sem_sessao', conta };

  let browser: any = null; let ctx: any = null; let page: any = null; let proxyUsado: string | null = null;
  try {
    const launchOpts: any = { headless: true, args: ['--no-sandbox', '--disable-dev-shm-usage', '--disable-blink-features=AutomationControlled'] };
    const temProxyLista = qtdProxiesConfigurados() > 0;
    const escolhido: any = temProxyLista ? await escolherProxy() : null;
    if (temProxyLista && (!escolhido || !escolhido.playwright)) {
      return { ok: false, erro: 'Nenhum aparelho de casa (proxy residencial) está online agora. Ligue um PC/celular da lista e tente de novo.', motivoFalha: 'sem_proxy', conta, duracaoMs: Date.now() - start };
    }
    if (escolhido && escolhido.playwright) {
      launchOpts.proxy = escolhido.playwright;
      proxyUsado = escolhido.node?.nome || escolhido.node?.host || 'casa';
      logI('usando proxy residencial', { proxy: proxyUsado });
    } else {
      logW('SEM proxy residencial — saindo pelo IP do servidor (Instagram provavelmente recusa)');
    }

    const chromium = await carregarChromium();
    browser = await chromium.launch(launchOpts);
    ctx = await browser.newContext({
      storageState: sess.storageState,
      userAgent: sess.userAgent || USER_AGENT_DEFAULT,
      viewport: { width: 1366, height: 820 },
      locale: 'pt-BR',
    });
    page = await ctx.newPage();
    page.setDefaultTimeout(TIMEOUT_NAV_MS);

    await page.goto('https://www.instagram.com/', { waitUntil: 'domcontentloaded', timeout: TIMEOUT_NAV_MS });
    await page.waitForTimeout(4000);
    await fecharPopups(page);

    const urlAgora = String(page.url() || '');
    if (/\/accounts\/login/i.test(urlAgora) || await page.locator('input[name="password"]').count().catch(() => 0)) {
      const s = await snap(page, 'login');
      await fecharTudo(browser);
      return { ok: false, erro: 'Sessão do Instagram expirou (caiu no login). Refaça o export da sessão pela conta.', motivoFalha: 'sessao_expirada', conta, proxyUsado, snap: s, duracaoMs: Date.now() - start };
    }
    if (/challenge|checkpoint/i.test(urlAgora)) {
      const s = await snap(page, 'checkpoint');
      await fecharTudo(browser);
      return { ok: false, erro: 'Instagram pediu verificação (checkpoint). Confirme a conta manualmente e refaça o export da sessão.', motivoFalha: 'checkpoint', conta, proxyUsado, snap: s, duracaoMs: Date.now() - start };
    }

    // ===== 1) Criar (barra lateral) =====
    const abriuCriar = await clicarPrimeiro(page, [
      'a:has(svg[aria-label="Novo post"])',
      'a:has(svg[aria-label="New post"])',
      'div[role="button"]:has(svg[aria-label="Novo post"])',
      'svg[aria-label="Novo post"]',
      'svg[aria-label="New post"]',
      'a[href="#"]:has-text("Criar")',
      'div[role="button"]:has-text("Criar")',
    ]);
    if (!abriuCriar) {
      const s = await snap(page, 'sem-criar');
      await fecharTudo(browser);
      return { ok: false, erro: 'Não achei o botão "Criar" no Instagram (UI mudou?).', motivoFalha: 'ui_mudou', conta, proxyUsado, snap: s, duracaoMs: Date.now() - start };
    }
    await page.waitForTimeout(1800);
    await fecharPopups(page);
    await snap(page, 'dbg-apos-criar'); // [+diag 11/12] estado logo apos clicar Criar

    // ===== 2) Vídeo ao vivo (submenu) =====
    let abriuLive = false;
    try {
      const alvo = page.getByText('Vídeo ao vivo', { exact: true }).first();
      if (await alvo.count().catch(() => 0)) { await alvo.click({ timeout: 6000 }).catch(() => { /* */ }); abriuLive = true; }
    } catch { /* */ }
    if (!abriuLive) {
      abriuLive = await clicarPrimeiro(page, [
        'div[role="button"]:has-text("Vídeo ao vivo")',
        'span:text-is("Vídeo ao vivo")',
        'div[role="button"]:has-text("Live video")',
        'span:text-is("Live video")',
      ]);
    }
    if (!abriuLive) {
      const s = await snap(page, 'sem-videoaovivo');
      await fecharTudo(browser);
      return { ok: false, erro: 'Não achei a opção "Vídeo ao vivo" no menu Criar.', motivoFalha: 'ui_mudou', conta, proxyUsado, snap: s, duracaoMs: Date.now() - start };
    }
    await page.waitForTimeout(2800);
    await fecharPopups(page);
    await snap(page, 'dbg-apos-videoaovivo'); // [+diag 11/12] estado apos clicar Video ao vivo

    // ===== 3) Tela "Adicionar detalhes": título + Avançar =====
    // tenta preencher titulo + Avançar com paciencia (popups intermitentes como "Ativar notificacoes" podem atrasar/bloquear)
    let avancou = false;
    for (let tent = 0; tent < 6 && !avancou; tent++) {
      await fecharPopups(page);
      try {
        const campoTitulo = page.locator('input[placeholder="Título"], input[placeholder="Title"]').first();
        if (await campoTitulo.count().catch(() => 0)) { await campoTitulo.fill(titulo).catch(() => { /* */ }); }
      } catch { /* */ }
      await page.waitForTimeout(700);
      avancou = await clicarPrimeiro(page, ['div[role="button"]:has-text("Avançar")', 'button:has-text("Avançar")', 'div[role="button"]:has-text("Next")', 'button:has-text("Next")']);
      if (!avancou) await page.waitForTimeout(2500);
    }
    if (!avancou) {
      const s = await snap(page, 'sem-avancar');
      await fecharTudo(browser);
      return { ok: false, erro: 'Não achei o botão "Avançar" na tela de detalhes.', motivoFalha: 'ui_mudou', conta, proxyUsado, snap: s, duracaoMs: Date.now() - start };
    }
    await snap(page, 'dbg-logo-apos-avancar'); // [+diag 11/12] estado imediatamente apos Avancar
    await page.waitForTimeout(4500);

    // [+ig-live-nuvem 11/12] Espera a TELA DE STREAMING carregar com POLL (ate ~34s).
    // No headless + proxy residencial, contas mais lentas (ex.: baixo) nao renderizavam
    // a tela de transmitir dentro do unico check de 4,5s e caiam em "ui_mudou". Agora
    // insistimos, fechando popups a cada volta, e so desistimos depois de ~34s.
    let naTelaStream = false;
    for (let tent = 0; tent < 15 && !naTelaStream; tent++) {
      await fecharPopups(page);
      naTelaStream = (await page.locator('text=Transmitir ao vivo').count().catch(() => 0)) > 0
        || (await page.locator('text=Chave de stream').count().catch(() => 0)) > 0
        || (await page.locator('text=software de streaming').count().catch(() => 0)) > 0
        || (await page.locator('text=software de transmissão').count().catch(() => 0)) > 0
        || (await page.locator('button[aria-haspopup="listbox"]').count().catch(() => 0)) > 0;
      if (!naTelaStream) await page.waitForTimeout(2000);
    }
    const sStream = await snap(page, naTelaStream ? 'tela-streaming' : 'apos-avancar');
    if (!naTelaStream) {
      await fecharTudo(browser);
      return { ok: false, erro: 'Avancei mas não cheguei na tela de streaming (UI diferente do esperado).', motivoFalha: 'ui_mudou', conta, proxyUsado, snap: sStream, duracaoMs: Date.now() - start };
    }

    // ===== 3.5) Garantir a CHAVE PERSISTENTE selecionada =====
    // A tela abre por padrão na "Single-use key" (efêmera). O motor empurra o vídeo na chave
    // PERSISTENTE; se o produtor estiver ouvindo a efêmera, o IG nunca reconhece o stream e o
    // "Transmitir ao vivo" não habilita. Então trocamos pro item persistente (badge Pronto/Conectado).
    try {
      const gatilho = page.locator('button[aria-haspopup="listbox"]').first();
      if (await gatilho.count().catch(() => 0)) {
        const txtAtual = String((await gatilho.textContent().catch(() => '')) || '');
        const jaPersistente = /Pronto|Conectad|Ready|Connected/i.test(txtAtual) && !/Single-use|uso único|Efêmer|Ephemeral/i.test(txtAtual);
        if (!jaPersistente) {
          await gatilho.click({ timeout: 6000 }).catch(() => { /* */ });
          await page.waitForTimeout(1200);
          const escolheu = await clicarPrimeiro(page, [
            '[role="option"]:has-text("Pronto")',
            '[role="option"]:has-text("Conectado")',
            '[role="option"]:has-text("Ready")',
            '[role="option"]:has-text("Connected")',
          ]);
          await page.waitForTimeout(1500);
          await snap(page, escolheu ? 'chave-persistente' : 'sem-opcao-persistente');
        } else {
          await snap(page, 'chave-persistente-ja');
        }
      }
    } catch (e: any) { logW('falha ao selecionar chave persistente (segue)', { e: String(e?.message || e) }); }

    // ===== 3.6) Produtor ARMADO -> mandar o motor COMEÇAR o push agora (ordem certa: sala -> push) =====
    // O IG só casa o stream com a transmissão se o push CONECTAR com a sala já aberta e armada na
    // chave persistente. Por isso o motor NÃO empurra antes: espera este gancho.
    try {
      if (typeof opts.onArmed === 'function') {
        logI('produtor armado na chave persistente — disparando push do motor (onArmed)');
        await opts.onArmed();
      }
    } catch (e: any) { logW('onArmed falhou (segue)', { e: String(e?.message || e) }); }

    // ===== 4) Adicionar link de venda =====
    let linkAdicionado = false;
    try {
      const abriuLink = await clicarPrimeiro(page, [
        'div[role="button"]:has-text("Adicionar link")',
        'button:has-text("Adicionar link")',
        'span:text-is("Adicionar link")',
      ]);
      if (abriuLink) {
        await page.waitForTimeout(1600);
        // o modal "Adicionar link" pede pra ESCOLHER "Link" (URL) x "Link do WhatsApp" ANTES de mostrar o campo da URL
        try {
          const radioUrl = page.locator('input[name="linkType"]').first();
          if (await radioUrl.count().catch(() => 0)) {
            await radioUrl.click({ force: true, timeout: 4000 }).catch(() => { /* */ });
          } else {
            await clicarPrimeiro(page, ['label:has-text("Adicionar um URL")', 'div[role="button"]:has-text("Adicionar um URL")', 'span:has-text("Adicionar um URL")']);
          }
        } catch { /* */ }
        await page.waitForTimeout(1000);
        const campoUrl = page.locator('input[name="url"], input[type="url"], input[placeholder*="URL" i], input[placeholder*="ttp" i]').first();
        if (await campoUrl.count().catch(() => 0)) {
          await campoUrl.click().catch(() => { /* */ });
          await campoUrl.fill(linkVenda).catch(() => { /* */ });
          // rotulo do botao de venda (opcional) — deixa o botao vermelho com um texto de venda
          try {
            const campoTit = page.locator('input[name="title"]').first();
            if (await campoTit.count().catch(() => 0)) { await campoTit.fill('Garantir minha vaga').catch(() => { /* */ }); }
          } catch { /* */ }
          await page.waitForTimeout(700);
          // PASSO 1: "Concluir" (aparece depois de preencher a URL) — NAO é "Concluído"
          const concluiu = await clicarPrimeiro(page, [
            'div[role="button"]:has-text("Concluir")',
            'button:has-text("Concluir")',
            'div[role="button"]:has-text("Concluído")',
            'button:has-text("Concluído")',
            'button:has-text("Done")',
          ]);
          await page.waitForTimeout(1300);
          // PASSO 2: "Confirmar" (volta pra tela da opcao e aplica o link, fechando o modal)
          const confirmou = await clicarPrimeiro(page, [
            'div[role="button"]:has-text("Confirmar")',
            'button:has-text("Confirmar")',
            'div[role="button"]:has-text("Salvar")',
            'button:has-text("Salvar")',
          ]);
          await page.waitForTimeout(1500);
          await snap(page, 'link-adicionado');
          linkAdicionado = concluiu || confirmou;
        } else {
          await snap(page, 'sem-campo-url-link');
        }
        // garante que o modal do link FECHOU, pra nao bloquear o clique em "Transmitir ao vivo"
        try {
          const aindaModal = (await page.locator('input[name="linkType"]').count().catch(() => 0)) > 0
            || (await page.locator('div[role="dialog"]:has-text("Adicionar link")').count().catch(() => 0)) > 0;
          if (aindaModal) { await page.keyboard.press('Escape').catch(() => { /* */ }); await page.waitForTimeout(900); }
        } catch { /* */ }
      } else {
        logW('não achei "Adicionar link" (segue sem o link)');
        await snap(page, 'sem-botao-link');
      }
    } catch (e: any) { logW('falha ao adicionar link (segue)', { e: String(e?.message || e) }); }

    // ===== 5) Transmitir ao vivo (VERIFICADO: só conta como no ar se a live REALMENTE abrir) =====
    const inicioGoLive = Date.now();
    let transmitiu = false;
    // garante que o modal do link nao ficou aberto bloqueando o botao
    try {
      for (let k = 0; k < 3; k++) {
        if ((await page.locator('input[name="linkType"]').count().catch(() => 0)) === 0) break;
        await page.keyboard.press('Escape').catch(() => { /* */ });
        await page.waitForTimeout(700);
      }
    } catch { /* */ }
    const jaNoAr = async (): Promise<boolean> => {
      try {
        return (await page.locator('text=Encerrar vídeo ao vivo').count().catch(() => 0)) > 0
          || (await page.locator('text=Encerrar video ao vivo').count().catch(() => 0)) > 0
          || (await page.locator('[role="button"]:has-text("Encerrar")').count().catch(() => 0)) > 0
          || (await page.locator('text=Registro De Eventos').count().catch(() => 0)) > 0;
      } catch { return false; }
    };
    while (Date.now() - inicioGoLive < TIMEOUT_GOLIVE_MS) {
      if (await jaNoAr()) { transmitiu = true; break; }
      // fecha o modal do link SO se ele estiver aberto (nunca Escape "no escuro" — isso cancelava a live comecando)
      try { if ((await page.locator('input[name="linkType"]').count().catch(() => 0)) > 0) { await page.keyboard.press('Escape').catch(() => { /* */ }); await page.waitForTimeout(700); } } catch { /* */ }
      // clica em TODOS os botoes "Transmitir ao vivo"/"Go live" visiveis e habilitados (pode haver 2 no DOM)
      let clicou = false;
      for (const sel of ['button:has-text("Transmitir ao vivo")', 'div[role="button"]:has-text("Transmitir ao vivo")', 'button:has-text("Go live")', 'div[role="button"]:has-text("Go live")']) {
        const botoes = page.locator(sel);
        const n = await botoes.count().catch(() => 0);
        for (let i = 0; i < n; i++) {
          const b = botoes.nth(i);
          if (await b.isVisible().catch(() => false) && !(await b.isDisabled().catch(() => false))) {
            await b.click({ timeout: 5000 }).catch(() => { /* */ });
            clicou = true;
          }
        }
      }
      if (clicou) {
        // a live pode levar alguns segundos pra abrir — espera ATE ~16s SEM dar Escape (Escape cancelaria a live)
        for (let w = 0; w < 8; w++) {
          await page.waitForTimeout(2000);
          if (await jaNoAr()) { transmitiu = true; break; }
        }
        if (transmitiu) break;
      }
      await page.waitForTimeout(2500);
    }
    const sFinal = await snap(page, transmitiu ? 'no-ar' : 'nao-transmitiu');
    if (!transmitiu) {
      await fecharTudo(browser);
      return { ok: false, erro: 'Cheguei no Live Producer mas a live NAO abriu (botao "Transmitir ao vivo" nao habilitou OU o clique nao confirmou o ao vivo).', motivoFalha: 'timeout', conta, proxyUsado, snap: sFinal, duracaoMs: Date.now() - start, linkAdicionado };
    }

    LIVES_IG.set(conta, { browser, ctx, page, inicio: Date.now(), titulo });
    logI('LIVE NO AR (navegador da nuvem mantido aberto)', { conta, proxyUsado, linkAdicionado });
    return { ok: true, conta, proxyUsado, snap: sFinal, duracaoMs: Date.now() - start, linkAdicionado };
  } catch (e: any) {
    try { if (browser) await fecharTudo(browser); } catch { /* */ }
    return { ok: false, erro: String(e?.message || e), motivoFalha: 'outro', conta, proxyUsado, duracaoMs: Date.now() - start };
  }
}

export async function pararLiveIgNuvem(conta: string): Promise<{ ok: boolean; erro?: string }> {
  const c = String(conta || '').trim().toLowerCase();
  const v = LIVES_IG.get(c);
  if (!v) return { ok: true };
  try {
    try {
      await clicarPrimeiro(v.page, [
        'div[role="button"]:has-text("Encerrar vídeo ao vivo")',
        'button:has-text("Encerrar vídeo ao vivo")',
        'div[role="button"]:has-text("Encerrar")',
        'div[role="button"]:has-text("End live")',
      ]);
      await v.page.waitForTimeout(800);
      await clicarPrimeiro(v.page, ['button:has-text("Encerrar agora")', 'button:has-text("End now")', 'button:has-text("Encerrar")']);
    } catch { /* */ }
    await fecharTudo(v.browser);
  } catch (e: any) {
    try { await fecharTudo(v.browser); } catch { /* */ }
  } finally {
    LIVES_IG.delete(c);
  }
  return { ok: true };
}

async function fecharTudo(browser: any): Promise<void> {
  try { await browser?.close?.(); } catch { /* */ }
}

async function fecharPopups(page: any): Promise<void> {
  try {
    await clicarPrimeiro(page, [
      'button:has-text("Agora não")',
      'button:has-text("Not Now")',
      'div[role="button"]:has-text("Agora não")',
      'button:has-text("Recusar cookies opcionais")',
      'button:has-text("Permitir todos os cookies")',
    ]);
  } catch { /* */ }
}

async function clicarPrimeiro(page: any, seletores: string[], soMarcarSeHabilitado = false): Promise<boolean> {
  for (const sel of seletores) {
    try {
      const loc = page.locator(sel).first();
      const n = await loc.count().catch(() => 0);
      if (!n) continue;
      if (soMarcarSeHabilitado) {
        const vis = await loc.isVisible().catch(() => false);
        const dis = await loc.isDisabled().catch(() => false);
        if (!vis || dis) continue;
      }
      await loc.click({ timeout: 6000 }).catch(() => { /* */ });
      return true;
    } catch { /* tenta o próximo */ }
  }
  return false;
}
