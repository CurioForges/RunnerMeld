// Playwright CLI run-code for dashboard-fixture.mjs. Run from .runtime/web-preview to save screenshots there.
async page => {
  const check = (condition, label) => { if (!condition) throw new Error(label); };
  const command = async name => (await page.request.post(new URL('/fixture/' + name,page.url()).href)).json();
  const calls = async () => (await page.request.get(new URL('/fixture/calls',page.url()).href)).json();
  const task = id => page.locator(`[data-task-key="${id}"]`);
  const timeline = id => task(id).locator('.task-timeline');
  const timeShares = id => timeline(id).locator('.task-time-segment').evaluateAll(nodes =>
    nodes.map(node => parseFloat(node.style.flexBasis)));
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
    const bottoms = [a,b].map(card => card.querySelector('.provider-capacity').getBoundingClientRect().bottom);
    return Math.abs(height(a) - height(b)) < 1 && a.offsetTop === b.offsetTop &&
      height(a.querySelector('.provider-usage')) > height(b.querySelector('.provider-usage')) &&
      Math.abs(bottoms[0] - bottoms[1]) < 1 && [a,b].every(card => {
        const groupRight = card.querySelector('.capacity-groups').getBoundingClientRect().right;
        return Math.abs(card.getBoundingClientRect().right - groupRight - 13) < 1;
      }) &&
      [a,b].every(card => card.scrollHeight <= card.clientHeight + 1);
  }),'desktop cards are equally tall and capacity strips line up at the bottom right');
  check(await cards.evaluateAll(cards => {
    const countLines = card => new Set([...card.querySelectorAll('.capacity-square')].map(square => square.getBoundingClientRect().top)).size;
    const heights = cards.map(card => card.getBoundingClientRect().height);
    const strips = cards.map(card => card.querySelector('.provider-capacity'));
    const linedUp = cards.every(card => {
      const square = card.querySelector('.capacity-square').getBoundingClientRect();
      const note = card.querySelector('.pool-note').getBoundingClientRect();
      return countLines(card) === 1 && Math.abs(square.top + square.height / 2 - (note.top + note.height / 2)) < 1;
    });
    strips.forEach(strip => { strip.hidden = true; });
    const unchanged = cards.every((card,i) => card.getBoundingClientRect().height === heights[i]);
    strips.forEach(strip => { strip.hidden = false; });
    return linedUp && unchanged && strips.every(strip => strip.textContent.trim() === '');
  }),'bare square strips share the bottom text line and add no card height');
  check(await page.locator('#provider-list .spec-row, #provider-list .runner-tile').count() === 0,'spec rows and runtime slots only appear in the runner matrix');
  check(await page.locator('#dashboard').getByRole('checkbox').count() === 0 && await page.locator('[data-spec-toggle]').count() === 0,'dashboard spec switches are removed');
  const north = cards.filter({has:page.getByRole('heading',{name:'Northstar Cloud',exact:true})});
  const capacity = id => north.getByRole('img',{name:new RegExp(` · ${id} · `)});
  const standard = capacity('linux-standard');
  const color = group => group.locator('.capacity-square').first().evaluate(node => getComputedStyle(node).backgroundColor);
  const linuxColor = await color(standard);
  const colors = await Promise.all([standard,capacity('linux-arm64'),capacity('linux-burst'),capacity('windows-standard')].map(color));
  check(new Set(colors).size === 4,'platform, architecture and specification distinguish the colors');
  check((await standard.getAttribute('aria-label')).includes('Linux · x64 · linux-standard · 并发上限 3') &&
    (await capacity('linux-arm64').getAttribute('aria-label')).includes('Linux · arm64 · linux-arm64 · 并发上限 2') &&
    (await standard.getAttribute('aria-label')).includes('共享池 托管运行器的备选规格'),'screen-reader names identify capacity, platform and shared-pool alternatives');
  check(await standard.locator('.capacity-square').count() === 3 && await capacity('linux-arm64').locator('.capacity-square').count() === 2 &&
    await capacity('linux-burst').locator('.capacity-square').count() === 1 && await capacity('windows-standard').locator('.capacity-square').count() === 2,
  'one square per reported spec capacity even with no shared headroom');
  check(await page.locator('#runner-list .runner-group').count() === 2,'runner specs are grouped by provider');
  check(await page.locator('#runner-list .st-constrained.runner-tile').count() === 5 &&
    await page.locator('#runner-list [data-key="linux-standard"] .runner-tile').count() === 2,'the runner matrix still shows the Cluster slots');
  const cloudSpec = page.locator('#runner-list [data-key="provider_northstar"] [data-key="linux-arm64"]');
  const localSpec = page.locator('#runner-list [data-key="provider_local"] [data-key="linux-arm64"]');
  check((await cloudSpec.locator('.spec-labels li').allTextContents()).join() === 'linux,linux-arm64,gpu' &&
    (await localSpec.locator('.spec-labels li').allTextContents()).join() === 'linux,linux-arm64,local',
  'identically named cloud and local specs show their own full registration labels');
  check(await page.locator('#runner-list [data-key="windows-lab"] .spec-labels').count() === 0 &&
    await page.locator('#provider-list .spec-labels').count() === 0,'missing labels are not inferred and runner labels only appear in the runner matrix');
  check(await page.locator('.analysis-card button').count() === 0,'the analysis card has no refresh button');
  check((await page.locator('.pool-row').first().textContent()).includes('占用 2 / 2'),'display authoritative shared pool occupancy');
  check(await task('demo-reclaim').count() === 1,'active and history are deduplicated');
  check(await task('demo-release').locator('time').count() === 4,'four timestamps on the released job');
  check(await task('demo-missing').locator('time').count() === 0,'missing facts are never displayed as timestamps');
  const releasedShares = await timeShares('demo-release');
  check([30,156,16].every((seconds,index) => Math.abs(releasedShares[index] - seconds / 202 * 100) < .02),
    'released shares use all three non-equal timestamp intervals');
  check(await timeline('demo-release').evaluate(bar => {
    const body = bar.parentElement.getBoundingClientRect();
    const bounds = bar.getBoundingClientRect();
    const marker = bar.querySelector('.task-timeline-end');
    const endpoint = marker.getBoundingClientRect();
    return bar.textContent.trim() === '' && bar.getAttribute('aria-label').includes('已释放') &&
      Math.abs(bounds.left - body.left - 1) < 1 && Math.abs(body.right - bounds.right - 1) < 1 &&
      Math.abs(body.bottom - bounds.bottom - 1) < 1 && bounds.height === 4 &&
      getComputedStyle(marker).position === 'absolute' && endpoint.width === 4 && endpoint.right === bounds.right;
  }),'the silent bar spans the bottom edge and its released marker takes no share width');
  const timelineColors = await timeline('demo-release').locator('.task-time-segment, .task-timeline-end').evaluateAll(nodes =>
    nodes.map(node => getComputedStyle(node).backgroundColor));
  check(timelineColors.join(';') === 'rgb(217, 119, 6);rgb(29, 78, 216);rgb(190, 24, 93);rgb(17, 24, 39)',
    'the rendered timeline uses amber, cobalt, magenta and charcoal in phase order');
  const channels = timelineColors.map(color => color.match(/\d+/g).map(Number));
  const luminance = rgb => rgb.map(channel => {
    const v = channel / 255;
    return v <= .04045 ? v / 12.92 : ((v + .055) / 1.055) ** 2.4;
  }).reduce((total,value,index) => total + value * [.2126,.7152,.0722][index],0);
  check(channels.every((rgb,index) => 1.05 / (luminance(rgb) + .05) >= 3 &&
    channels.slice(index + 1).every(other => Math.hypot(...rgb.map((value,i) => value - other[i])) >= 120)),
  'every computed color contrasts with the card and is well separated from the other three');
  check(await task('demo-release').locator('.resource-phase.st-creating').evaluate(node =>
    getComputedStyle(node).backgroundColor === 'rgb(230, 241, 253)'), 'the phase capsule keeps its original color');
  check(!await timeline('demo-missing').isVisible() && (await timeShares('demo-create')).join() === '100,0,0',
    'an incomplete task has no ratio bar while a creating task uses only its elapsed stage');
  const busyShare = (await timeShares('demo-run'))[1];
  await page.waitForFunction(before => parseFloat(document.querySelector('[data-task-key="demo-run"] .task-time-segment.st-busy').style.flexBasis) > before,busyShare);
  check((await timeShares('demo-release')).every((share,index) => share === releasedShares[index]),'released shares stay frozen while the active clock ticks');
  for (const id of ['demo-missing','demo-create']) {
    check(await task(id).locator('a, [tabindex]').count() === 0 &&
      !await task(id).locator('.task-link-indicator').isVisible(),'unsafe or missing URL leaves a plain unfocusable card without an arrow');
  }
  const link = task('demo-run').getByRole('link',{name:'build / desktop-linux',exact:true});
  const releasedTask = task('demo-release');
  check(await task('demo-run').locator('a').count() === 1 && await link.getAttribute('target') === '_blank' &&
    await link.getAttribute('rel') === 'noopener noreferrer','one native task link retains safe new-tab navigation');
  check(await link.evaluate(node => {
    const card = node.closest('article');
    const bounds = node.getBoundingClientRect();
    const frame = card.getBoundingClientRect();
    const title = node.querySelector('.resource-card-title');
    return card.firstElementChild === node && node.tabIndex === 0 && bounds.width === frame.width &&
      bounds.height === frame.height && !title.querySelector('a') && getComputedStyle(title).textDecorationLine === 'none';
  }),'the anchor covers the whole article including its padding and the title keeps normal styling');
  const releasedArrow = releasedTask.locator('.task-result + .task-link-indicator svg');
  check(await releasedArrow.isVisible() && await releasedArrow.getAttribute('aria-hidden') === 'true','the decorative arrow sits beside the result');
  await page.screenshot({path:'desktop-history-regression.png',fullPage:true,animations:'allow'});

  await page.context().route('https://forge.example/**',route => route.fulfill({contentType:'text/html',body:'<title>Mock task detail</title>'}));
  const taskUrl = 'https://forge.example/preview/desktop/actions/runs/71';
  const activateTask = async action => {
    const [tab] = await Promise.all([page.context().waitForEvent('page'), action()]);
    try {
      await tab.waitForURL(taskUrl);
      check(await tab.title() === 'Mock task detail','navigation reaches the intercepted mock destination');
      check(await tab.evaluate(() => window.opener === null && document.referrer === ''),'the mock destination opens without an opener or referrer');
    } finally {
      await tab.close();
    }
  };
  await activateTask(() => timeline('demo-run').click());
  await page.getByRole('button',{name:'Harbor Local 设置'}).focus();
  await page.keyboard.press('Tab');
  check(await link.evaluate(node => node === document.activeElement && node.matches(':focus-visible')),'Tab focuses the card with a visible outline');
  await activateTask(() => page.keyboard.press('Enter'));

  const providerSettings = page.getByRole('button',{name:'Northstar Cloud 设置'});
  const providerRefresh = page.getByRole('button',{name:'刷新 Northstar Cloud 的额度和状态'});
  await providerSettings.focus();
  await page.keyboard.press('Shift+Tab');
  await page.evaluate(() => {
    window.fixtureNodes = ['#dashboard','.provider-card','.runner-tile','[data-task-key="demo-run"]','.capacity-square','[data-task-key="demo-run"] a','[data-task-key="demo-run"] [aria-current]']
      .map(selector => [selector,document.querySelector(selector)]);
    window.fixturePulse = window.fixtureNodes.at(-1)[1].getAnimations()[0];
    window.fixtureTaskLink = document.querySelector('[data-task-key="demo-run"] a');
  });
  await command('repeat');
  await page.waitForTimeout(120);
  check(await page.evaluate(() => window.fixtureNodes.every(([selector,node]) => document.querySelector(selector) === node)), 'repeated SSE preserves dashboard, provider, slot, card and pulse nodes');
  check(await page.evaluate(() => window.fixturePulse && window.fixturePulse.effect.target.getAnimations()[0] === window.fixturePulse), 'repeated SSE preserves the current animation');
  check(await providerRefresh.evaluate(node => document.activeElement === node && node.matches(':focus-visible')),'provider refresh keeps visible keyboard focus across SSE');

  const oldTop = await task('demo-run').evaluate(async node => {
    node.querySelector('a').focus({preventScroll:true});
    // Keep the row visible without reaching the near-bottom history pagination observer.
    window.scrollTo(0,window.scrollY + node.getBoundingClientRect().top - (window.innerHeight - 260));
    await new Promise(requestAnimationFrame);
    return node.getBoundingClientRect().top;
  });
  await command('advance');
  await task('demo-run').locator('.st-releasing[aria-current]').waitFor();
  const runner = page.locator('#runner-list [data-key="northstar-07"]');
  check(await runner.evaluate(node => node.classList.contains('st-releasing') && node === window.fixtureNodes[2][1]),'runner state push updates the same slot in the independent matrix');
  check(await link.evaluate(node => document.activeElement === node && node === window.fixtureTaskLink),'task link keeps its node and focus after phase changes');
  const newTop = await task('demo-run').evaluate(node => node.getBoundingClientRect().top);
  check(Math.abs(newTop - oldTop) <= 1,`in-view task retains its scroll position (${oldTop} to ${newTop})`);
  check(await page.locator('#count-busy').textContent() === '0' && await page.locator('#count-releasing').textContent() === '2','counts follow the owner push');
  check((await task('demo-run').locator('.task-result').textContent()).includes('成功'),'result appears separately from reclaiming');
  check(await task('demo-run').locator('[aria-current]').evaluate(node => getComputedStyle(node).animationName) === 'resource-phase-pulse','new phase animates');
  const reclaimingShare = (await timeShares('demo-run'))[2];
  await page.waitForFunction(before => parseFloat(document.querySelector('[data-task-key="demo-run"] .task-time-segment.st-releasing').style.flexBasis) > before,reclaimingShare);
  await command('release');
  await task('demo-run').locator('.st-released[aria-current]').waitFor();
  check(await task('demo-run').count() === 1 && await task('demo-run').getAttribute('data-task-mode') === 'history','one card moves to history');
  check(await task('demo-run').evaluate(node => node === window.fixtureNodes[3][1]),'active-to-history transition retains the task node');
  check(await link.evaluate(node => document.activeElement === node && node === window.fixtureTaskLink),'moving to history preserves the same focused link');
  check(await timeline('demo-run').locator('.task-timeline-end').isVisible() &&
    await timeline('demo-run').getAttribute('data-live-timeline') === null,'transition to released stops the live updates');

  const isOverviewRefresh = res => new URL(res.url()).pathname === '/api/overview' && new URL(res.url()).searchParams.get('refresh') === '1';
  await providerRefresh.focus();
  await Promise.all([
    page.waitForResponse(isOverviewRefresh),
    page.keyboard.press('Enter'),
  ]);
  const topRefresh = page.locator('.topbar').getByRole('button',{name:'刷新总览'});
  const [overview] = await Promise.all([
    page.waitForResponse(isOverviewRefresh),
    topRefresh.click(),
  ]);
  check(overview.ok() && (await calls()).actions.some(action => action.message === 'ReconcileProvider'),'top-bar refresh and provider refresh use their existing APIs');
  await providerSettings.click();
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
    getComputedStyle(document.querySelector('.runner-tile')).transitionDuration === '0s' &&
    getComputedStyle(document.querySelector('.task-time-segment')).transitionDuration === '0s'),'reduced-motion disables dashboard, stage, chart and timeline motion');
  await page.screenshot({path:'mobile-history-regression.png',fullPage:true});
  await page.setViewportSize({width:320,height:720});
  await command('capacity-change');
  await north.getByRole('img',{name:/linux-standard · 并发上限 32/}).waitFor();
  check(await fit(),'320px mobile fits a large reported capacity');
  await command('label-change');
  await localSpec.getByText('<strong>literal</strong>',{exact:true}).waitFor();
  check(await fit() && await localSpec.locator('.spec-labels').evaluate(labels => {
    const rect = labels.getBoundingClientRect();
    const chips = Array.from(labels.children, node => node.getBoundingClientRect());
    return new Set(chips.map(chip => chip.top)).size > 1 &&
      chips.every(chip => chip.left >= rect.left - 1 && chip.right <= rect.right + 1) &&
      !labels.querySelector('strong');
  }) && (await cloudSpec.locator('.spec-labels li').allTextContents()).join() === 'linux,linux-arm64,gpu',
  'long pushed labels wrap at 320px, stay escaped, and only update their owning spec');
  check(await link.locator('dl').isVisible() && await link.locator('.task-link-indicator').isVisible(),
    'the whole-card link and arrow fit at 320px');
  check(await timeline('demo-release').evaluate(bar => bar.getBoundingClientRect().width === bar.parentElement.clientWidth),
    'the duration bar spans the whole card at 320px');
  check(await standard.locator('.capacity-square').count() === 32 && await color(standard) === linuxColor &&
    await north.locator('.capacity-square').evaluateAll(squares => new Set(squares.map(square => square.getBoundingClientRect().top)).size === 1 &&
      squares.every(square => square.getBoundingClientRect().width > 0)),
  'all capacity squares fit in one row and keep their color across live updates');
  check(await capacity('windows-standard').count() === 0 &&
    await page.locator('#runner-list [data-key="windows-standard"] .runner-tile').count() === 2,
  'missing capacity does not create squares from the live runner slots');
  check(await cards.last().evaluate(card => {
    const footer = card.querySelector('.provider-foot');
    const height = card.getBoundingClientRect().height;
    const hasStrip = Boolean(footer.querySelector('.capacity-square'));
    footer.hidden = true;
    const unchanged = card.getBoundingClientRect().height === height;
    footer.hidden = false;
    return hasStrip && unchanged && !footer.querySelector('.pool-note');
  }),'cards without a shared-pool note use the existing bottom inset');
  await page.setViewportSize({width:390,height:844});
  const openPages = (await calls()).history.length;
  await page.locator('#task-feed-more').scrollIntoViewIfNeeded();
  await task('demo-older').waitFor();
  check((await timeShares('demo-older'))[1] === 0 && await task('demo-older').locator('.task-time-segment.st-busy').evaluate(node => node.offsetWidth === 0),
    'recorded zero execution takes no space in the bar');
  check((await calls()).history.slice(openPages).includes('demo+/='),'scroll paginates using the exact opaque cursor');
  check(await task('demo-release').count() === 1,'overlapping history pages are deduplicated');

  const older = task('demo-older');
  const olderBadge = older.locator('.task-history-unconfirmed');
  await older.locator('.st-releasing[aria-current]').waitFor();
  await older.scrollIntoViewIfNeeded();
  const olderShares = (await timeShares('demo-older')).join(',');
  await older.evaluate(node => {
    window.fixtureOlder = node;
    window.fixtureOlderTop = node.getBoundingClientRect().top;
    node.querySelector('a').focus({preventScroll:true});
  });
  const activeClock = task('demo-run').locator('[data-resource-started]');
  const clocks = async () => JSON.stringify([await activeClock.textContent(),await timeShares('demo-run'),await timeShares('demo-release')]);
  const beforeDisconnect = await calls();
  await command('disconnect');
  await waitText('#conn-pill','连接已中断');
  const paused = await clocks();
  check(await page.locator('#overview-notice').isVisible() && await page.locator('#count-busy').textContent() === '—','disconnection is visible and stale numbers are cleared');
  await olderBadge.waitFor();
  await command('release-older');
  await page.waitForFunction(async before => (await (await fetch('/fixture/calls')).json()).refresh > before,beforeDisconnect.refresh);
  check(await clocks() === paused,'clock and proportions stay frozen over multiple ticks and a cached reconnect');
  check((await calls()).history.length === beforeDisconnect.history.length,'a cached reconnect does not start history recovery');
  const providerTime = await north.locator('.provider-meta time').getAttribute('datetime');
  await command('provider-only');
  await page.waitForFunction(previous => document.querySelector('#provider-list [data-key="provider_northstar"] time').dateTime !== previous,providerTime);
  await page.waitForTimeout(1050);
  check(await clocks() === paused && await olderBadge.isVisible(),'an unrelated provider push does not thaw clocks or confirm history');
  check((await timeShares('demo-older')).join(',') === olderShares,'history proportions stay fixed until a confirmed row is received');
  await page.screenshot({path:'history-paused.png'});
  await command('fresh-cluster');
  await waitText('#conn-pill','服务在线');
  await older.locator('.st-released[aria-current]').waitFor();
  const releaseTime = await older.locator('.task-times > div:last-child time').getAttribute('datetime');
  check(releaseTime && !await olderBadge.isVisible() && await older.count() === 1,'reconnect updates second-page release and timestamp without manual pagination or a duplicate');
  check((await calls()).history.slice(beforeDisconnect.history.length).join('|') === '|demo+/=',
    'recovery requests exactly the two previously read native pages');
  check(await older.evaluate(node => node === window.fixtureOlder && node.querySelector('a') === document.activeElement &&
    Math.abs(node.getBoundingClientRect().top - window.fixtureOlderTop) < 2),'an updated second-page card keeps its node, keyboard focus and scroll anchor');
  await page.screenshot({path:'history-recovered.png'});
  await page.waitForFunction(paused => JSON.stringify([
    document.querySelector('[data-task-key="demo-run"] [data-resource-started]').textContent,
    Array.from(document.querySelectorAll('[data-task-key="demo-run"] .task-time-segment'),node => parseFloat(node.style.flexBasis)),
    Array.from(document.querySelectorAll('[data-task-key="demo-release"] .task-time-segment'),node => parseFloat(node.style.flexBasis)),
  ]) !== paused,paused);
  check(JSON.stringify(await timeShares('demo-release')) === JSON.stringify(JSON.parse(paused)[2]),'terminal history remains frozen after recovery');

  const retryStart = await calls();
  await command('disconnect');
  await waitText('#conn-pill','连接已中断');
  await command('fail-history-second');
  await page.waitForFunction(async before => (await (await fetch('/fixture/calls')).json()).refresh > before,retryStart.refresh);
  await command('fresh-cluster');
  await waitText('#history-message','暂时无法确认历史');
  check(await olderBadge.isVisible() && !await task('demo-release').locator('.task-history-unconfirmed').isVisible(),
    'a failed second revalidation page leaves only its unconfirmed cards marked');
  await page.screenshot({path:'history-retry-pending.png'});
  await page.getByRole('button',{name:'重试',exact:true}).click();
  await olderBadge.waitFor({state:'hidden'});
  check((await calls()).history.slice(retryStart.history.length).join('|') === '|demo+/=|demo+/=' &&
    await older.locator('.task-times > div:last-child time').getAttribute('datetime') === releaseTime && await older.count() === 1,
  'retry resumes the failed cursor and unchanged recovered history stays stable');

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
  return 'Passed second-page release recovery, exact-cursor retry, unchanged history, stable DOM and scroll, frozen clocks through cached/provider pushes, fresh Cluster resume, and existing Web regressions.';
}
