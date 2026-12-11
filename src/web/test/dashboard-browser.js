// Playwright CLI run-code for dashboard-fixture.mjs. Run from .runtime/web-preview to save screenshots there.
async page => {
  const check = (condition, label) => { if (!condition) throw new Error(label); };
  const command = async name => (await page.request.post(new URL('/fixture/' + name,page.url()).href)).json();
  const calls = async () => (await page.request.get(new URL('/fixture/calls',page.url()).href)).json();
  const task = id => page.locator(`[data-task-key="${id}"]`);
  const waitText = async (selector, text) => {
    await page.waitForFunction(([selector,text]) => document.querySelector(selector)?.textContent.includes(text),[selector,text]);
  };
  const fit = () => page.evaluate(() => document.documentElement.scrollWidth <= innerWidth);
  const applicationErrors = [];
  page.on('pageerror', error => applicationErrors.push(error.message));

  await page.setViewportSize({width:1366,height:850});
  await page.emulateMedia({reducedMotion:'no-preference'});
  await command('reset');
  await page.reload();
  await task('demo-release').waitFor();
  await page.locator('.metric-segment.busy').evaluate(element => Promise.all(element.getAnimations().map(animation => animation.finished)));
  check(await fit(),'desktop must fit its viewport');
  const sections = () => page.locator('.dashboard > section').evaluateAll(nodes => nodes.map(node => node.getAttribute('aria-labelledby')).join());
  const order = 'dashboard-title,matrix-title,runner-matrix-title,task-title';
  check(await sections() === order,'all four sections appear in the required order');
  const cards = page.locator('.provider-card');
  check(await cards.count() === 2,'both dynamic providers');
  check(await cards.evaluateAll(([a,b]) => {
    const height = el => el.getBoundingClientRect().height;
    return Math.abs(height(a) - height(b)) < 1 && a.offsetTop === b.offsetTop &&
      height(a.querySelector('.provider-usage')) > height(b.querySelector('.provider-usage')) &&
      [a,b].every(card => card.scrollHeight <= card.clientHeight + 1);
  }),'desktop provider cards share a row and are equally tall without clipping unequal content');
  check(await page.locator('#provider-list .spec-row, #provider-list .runner-tile, #provider-list [data-spec-toggle]').count() === 0,'spec rows, slots and switches only appear in the runner matrix');
  check(await page.locator('#runner-list .runner-group').count() === 2,'runner specs are grouped by provider');
  check(await page.locator('#runner-list .st-constrained.runner-tile').count() === 2,'shared pool limits both specs in the runner matrix');
  check(await page.locator('.analysis-card button').count() === 0,'the analysis card has no refresh button');
  check((await page.locator('.pool-row').first().textContent()).includes('占用 2 / 2'),'display authoritative shared pool occupancy');
  check(await task('demo-reclaim').count() === 1,'active and history are deduplicated');
  check(await task('demo-release').locator('time').count() === 4,'four timestamps on the released job');
  check(await task('demo-missing').locator('time').count() === 0,'missing facts are never displayed as timestamps');
  check(await task('demo-missing').locator('a').count() === 0,'unsafe task URL has no link');
  const link = task('demo-run').getByRole('link');
  check(await link.getAttribute('rel') === 'noopener noreferrer','safe task navigation');
  await page.screenshot({path:'desktop-split-matrices.png',fullPage:true,animations:'allow'});

  const switcher = page.locator('#runner-list').getByRole('checkbox',{name:'启用 linux-standard',exact:true});
  await switcher.focus();
  await page.evaluate(() => {
    window.fixtureNodes = ['#dashboard','.provider-card','.runner-tile','[data-task-key="demo-run"]','[data-task-key="demo-run"] [aria-current]']
      .map(selector => [selector,document.querySelector(selector)]);
    window.fixturePulse = window.fixtureNodes.at(-1)[1].getAnimations()[0];
  });
  await command('repeat');
  await page.waitForTimeout(120);
  check(await page.evaluate(() => window.fixtureNodes.every(([selector,node]) => document.querySelector(selector) === node)), 'repeated SSE preserves dashboard, provider, slot, card and pulse nodes');
  check(await page.evaluate(() => window.fixturePulse && window.fixturePulse.effect.target.getAnimations()[0] === window.fixturePulse), 'repeated SSE preserves the current animation');
  check(await switcher.evaluate(node => document.activeElement === node && node.matches(':focus-visible')), 'focused switch keeps visible keyboard focus');
  await page.keyboard.press('Space');
  await page.waitForFunction(() => document.querySelector('[data-spec-toggle="provider_northstar|linux-standard"]').nextElementSibling.textContent === '已停用');
  const actions = (await calls()).actions;
  check(actions.some(action => action.message === 'SetProviderEnabled' && action.body.enabled === false),'keyboard control uses the provider API');
  check(await switcher.evaluate(node => document.activeElement === node),'switch keeps focus after its update');

  await link.focus();
  await page.evaluate(() => window.scrollBy(0,130));
  const oldTop = await task('demo-run').evaluate(node => node.getBoundingClientRect().top);
  await command('advance');
  await task('demo-run').locator('.st-releasing[aria-current]').waitFor();
  const runner = page.locator('#runner-list [data-key="northstar-07"]');
  check(await runner.evaluate(node => node.classList.contains('st-releasing') && node === window.fixtureNodes[2][1]),'runner state push updates the same slot in the independent matrix');
  check(await link.evaluate(node => document.activeElement === node),'task link keeps focus after phase changes');
  check(Math.abs(await task('demo-run').evaluate(node => node.getBoundingClientRect().top) - oldTop) <= 1,'in-view task retains its scroll position');
  check(await page.locator('#count-busy').textContent() === '0' && await page.locator('#count-releasing').textContent() === '2','counts follow the owner push');
  check((await task('demo-run').locator('.task-result').textContent()).includes('成功'),'result appears separately from reclaiming');
  check(await task('demo-run').locator('[aria-current]').evaluate(node => getComputedStyle(node).animationName) === 'resource-phase-pulse','new phase animates');
  await command('release');
  await task('demo-run').locator('.st-released[aria-current]').waitFor();
  check(await task('demo-run').count() === 1 && await task('demo-run').getAttribute('data-task-mode') === 'history','one card moves to history');
  check(await task('demo-run').evaluate(node => node === window.fixtureNodes[3][1]),'active-to-history transition retains the task node');
  check(await link.evaluate(node => document.activeElement === node),'state transition preserves link focus');

  const isOverviewRefresh = res => new URL(res.url()).pathname === '/api/overview' && new URL(res.url()).searchParams.get('refresh') === '1';
  await Promise.all([
    page.waitForResponse(isOverviewRefresh),
    page.getByRole('button',{name:'刷新 Northstar Cloud 的额度和状态'}).click(),
  ]);
  const topRefresh = page.locator('.topbar').getByRole('button',{name:'刷新总览'});
  const [overview] = await Promise.all([
    page.waitForResponse(isOverviewRefresh),
    topRefresh.click(),
  ]);
  check(overview.ok() && (await calls()).actions.some(action => action.message === 'ReconcileProvider'),'top-bar refresh and provider refresh use their existing APIs');
  await page.getByRole('button',{name:'Northstar Cloud 设置'}).click();
  const secret = page.locator('input[type=password]');
  await secret.waitFor();
  check(await secret.inputValue() === '' && (await secret.getAttribute('placeholder')).includes('已配置'),'configured secret stays blank');
  const save = page.waitForRequest(req => req.method() === 'PUT' && req.url().includes('/api/settings/'));
  await page.getByRole('button',{name:'保存设置'}).click();
  check(!Object.hasOwn((await save).postDataJSON().values,'api_token'),'an empty secret is never sent');
  await waitText('#form-msg','没有操作权限');
  await page.getByRole('button',{name:'返回总览'}).click();
  await page.locator('#dashboard').waitFor();

  await command('reset');
  await page.setViewportSize({width:390,height:844});
  await page.emulateMedia({reducedMotion:'reduce'});
  await page.reload();
  await task('demo-release').waitFor();
  check(await fit(),'mobile must fit its viewport');
  check(await sections() === order && await cards.evaluateAll(([a,b]) =>
    b.offsetTop > a.offsetTop && a.offsetHeight > b.offsetHeight),'mobile provider cards stack at their natural heights');
  check(await page.evaluate(() => matchMedia('(prefers-reduced-motion: reduce)').matches &&
    getComputedStyle(document.querySelector('#dashboard')).animationName === 'none' &&
    getComputedStyle(document.querySelector('[aria-current="step"]')).animationName === 'none' &&
    getComputedStyle(document.querySelector('.metric-segment')).transitionDuration === '0s' &&
    getComputedStyle(document.querySelector('.runner-tile')).transitionDuration === '0s'),'reduced-motion disables dashboard, stage, chart and tile motion');
  await page.screenshot({path:'mobile-split-matrices.png',fullPage:true});
  await page.setViewportSize({width:320,height:720});
  check(await fit(),'320px mobile must fit its viewport');
  await page.setViewportSize({width:390,height:844});
  const openPages = (await calls()).history.length;
  await page.locator('#task-feed-more').scrollIntoViewIfNeeded();
  await task('demo-older').waitFor();
  check((await calls()).history.slice(openPages).includes('demo+/='),'scroll paginates using the exact opaque cursor');
  check(await task('demo-release').count() === 1,'overlapping history pages are deduplicated');

  const beforeDisconnect = (await calls()).history.length;
  await command('disconnect');
  await waitText('#conn-pill','连接已中断');
  check(await page.locator('#overview-notice').isVisible() && await page.locator('#count-busy').textContent() === '—','disconnection is visible and stale numbers are cleared');
  await waitText('#conn-pill','服务在线');
  await page.waitForFunction(async before => (await (await fetch('/fixture/calls')).json()).history.length > before,beforeDisconnect);
  check(await task('demo-older').count() === 1,'reconnect keeps already-loaded older tasks');

  await command('fail-history');
  await page.reload();
  await page.getByRole('button',{name:'重试',exact:true}).waitFor();
  check((await page.locator('#history-message').textContent()).includes('无法加载'),'first-page error is visible');
  await page.getByRole('button',{name:'重试',exact:true}).click();
  await task('demo-release').waitFor();
  check((await calls()).history.filter(cursor => cursor === null).length > 1,'retry without a cursor loads the first page');

  await command('partial');
  await page.reload();
  await page.locator('#overview-notice').waitFor();
  check(await page.locator('#count-busy').textContent() === '—','incomplete snapshot does not invent zeros');
  check(await page.getByRole('button',{name:'刷新总览'}).isVisible(),'incomplete snapshot keeps manual refresh');
  await command('empty');
  await page.reload();
  await page.getByText('暂无任务',{exact:true}).waitFor();
  check(await page.locator('#count-busy').textContent() === '0','complete empty snapshot shows known zero');
  check(await fit() && applicationErrors.length === 0,'no horizontal overflow or uncaught JavaScript errors');
  await command('reset');
  return 'Passed four-section order, equal-height desktop cards, natural mobile heights, 390/320px fitting, independent runner updates and controls, header refresh, and existing dashboard regressions.';
}
