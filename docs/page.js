import { Balancer } from './sim.js';

const $ = (selector) => document.querySelector(selector);
const STEP = 0.05;
const STORY = {
  fine: ['All three servers work.', 'Both balancers do well. Now break server 2.'],
  crashed: ['Server 2 crashed. It refuses every request.', 'The simple one keeps sending requests there until its next check. This one moves them to another server at once.'],
  hung: ['Server 2 is frozen. It accepts requests but never answers.', 'This is harder to notice than a crash. After 5 seconds, this balancer tries one other server. The simple one gives up.'],
  slow: ['Server 2 is 10 times slower, but it still works.', 'Taking turns fills the slow server. Sending to the least busy one keeps most requests away from it.'],
};
const LABEL = { fine: 'Working', crashed: 'Crashed', hung: 'Frozen', slow: 'Slow' };
const sides = [{ box: $('#simple'), smart: false }, { box: $('#mine'), smart: true }];

/** Every button starts fresh: 7.5 calm seconds, so server 2 fails halfway between two health checks. */
function start(side) {
  side.sim = new Balancer(side.smart);
  for (let t = 0; t < 7.5; t += STEP) side.sim.step(STEP);
  side.sim.reset();
}

for (const side of sides) {
  start(side);
  const { box, sim } = side;
  box.querySelector('.lanes').innerHTML = sim.servers.map((s) => `<li><b>Server ${s.n}</b><span class="state"></span><span class="slots" aria-hidden="true">${'<i></i>'.repeat(12)}</span></li>`).join('');
}

function draw() {
  for (const { box, sim } of sides) {
    [...box.querySelectorAll('.lanes li')].forEach((lane, k) => {
      const s = sim.servers[k];
      lane.className = `${s.state}${s.used ? '' : ' skipped'}`;
      lane.querySelector('.state').textContent = `${LABEL[s.state]}, ${s.used ? 'gets requests' : 'skipped'}`;
      lane.querySelectorAll('i').forEach((slot, n) => slot.classList.toggle('on', n < s.jobs.length));
    });
    box.querySelector('.answered').textContent = sim.answered;
    box.querySelector('.lost').textContent = sim.lost;
    box.querySelector('.lost').parentElement.classList.toggle('some', sim.lost > 0);
    box.querySelector('.wait').textContent = sim.answered ? `${(sim.waited / sim.answered).toFixed(1)} s` : '-';
  }
}

function set(state) {
  for (const side of sides) { start(side); side.sim.servers[1].state = state; }
  document.querySelectorAll('[data-state]').forEach((b) => b.setAttribute('aria-pressed', b.dataset.state === state));
  $('#story').innerHTML = `<b>${STORY[state][0]}</b> ${STORY[state][1]}`;
  draw();
}

let running = !matchMedia('(prefers-reduced-motion:reduce)').matches, seen = true, last = 0, owed = 0;
function label() { $('#pause').textContent = running ? 'Pause' : 'Play'; }
function frame(now) {
  if (running && seen) {
    owed += Math.min((now - last) / 1000, 0.25); // a tab that slept does not jump ahead
    if (owed >= STEP) {
      for (; owed >= STEP; owed -= STEP) for (const { sim } of sides) sim.step(STEP);
      draw();
    }
  }
  last = now;
  requestAnimationFrame(frame);
}

$('#break').addEventListener('click', (event) => {
  const button = event.target.closest('[data-state]');
  if (!button) return;
  running = true;
  label();
  set(button.dataset.state);
});
$('#pause').addEventListener('click', () => { running = !running; label(); });
new IntersectionObserver(([entry]) => { seen = entry.isIntersecting; }).observe($('#demo'));
label();
set('fine');
requestAnimationFrame(frame);
