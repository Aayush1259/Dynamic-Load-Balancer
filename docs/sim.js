// A small model of the balancer. Times are in seconds. The rules follow app/balancer.py.
const CLIENTS = 12, CHECK_EVERY = 5, TIMEOUT = 5, MAX_STRIKES = 3;

export class Balancer {
  /** smart: least connections, a second try and three strikes. Otherwise: take turns and never try again. */
  constructor(smart, seed = 7) {
    Object.assign(this, { smart, seed, clock: 0, turn: 0 });
    this.servers = [1, 2, 3].map((n) => ({ n, state: 'fine', used: true, strikes: 0, jobs: [] }));
    this.idle = Array.from({ length: CLIENTS }, (_, i) => i * 0.05); // when each client sends its next request
    this.reset();
  }

  reset() { this.answered = this.lost = this.moved = this.waited = 0; }

  random() { return (this.seed = (this.seed * 16807) % 2147483647) / 2147483647; }

  pick(tried) {
    const anyUsed = this.servers.some((s) => s.used);
    const open = this.servers.filter((s) => (s.used || (this.smart && !anyUsed)) && !tried.has(s.n));
    if (!open.length) return null;
    return this.smart ? open.reduce((a, b) => (b.jobs.length < a.jobs.length ? b : a)) : open[this.turn++ % open.length];
  }

  strike(server) { if (this.smart && ++server.strikes >= MAX_STRIKES) server.used = false; }

  lose() { this.lost++; this.idle.push(this.clock + 0.5); }

  send(job) {
    for (;;) {
      const server = this.pick(job.tried);
      if (!server) return this.lose();
      if (server.state !== 'crashed') { server.jobs.push(Object.assign(job, { sent: this.clock })); return undefined; }
      if (!this.smart) return this.lose();
      server.used = false; // it refused the connection, so stop using it and try the next one
      job.tried.add(server.n);
      this.moved++;
    }
  }

  again(job, server, hung) {
    this.strike(server);
    if (!this.smart || (hung && job.timedOut)) return this.lose();
    job.tried.add(server.n);
    job.timedOut ||= hung;
    this.moved++;
    return this.send(job);
  }

  step(dt) {
    const before = this.clock;
    this.clock += dt;
    if (Math.floor(before / CHECK_EVERY) !== Math.floor(this.clock / CHECK_EVERY)) {
      for (const s of this.servers) {
        const well = s.state === 'fine' || s.state === 'slow';
        if (well && !s.used) s.strikes = 0;
        s.used = well;
      }
    }
    for (const s of this.servers) {
      for (const job of [...s.jobs]) {
        const hung = this.clock - job.sent >= TIMEOUT;
        if (s.state === 'fine') job.left -= dt;
        if (s.state === 'slow') job.left -= dt / 10;
        if (job.left > 0 && !hung && s.state !== 'crashed') continue;
        s.jobs.splice(s.jobs.indexOf(job), 1);
        if (job.left > 0) { this.again(job, s, hung && s.state !== 'crashed'); continue; }
        s.strikes = 0;
        this.answered++;
        this.waited += this.clock - job.start;
        this.idle.push(this.clock + 0.05);
      }
    }
    const due = this.idle.filter((t) => t <= this.clock);
    this.idle = this.idle.filter((t) => t > this.clock);
    for (const _ of due) this.send({ start: this.clock, left: 0.3 + this.random() * 0.15, tried: new Set(), timedOut: false });
  }
}
