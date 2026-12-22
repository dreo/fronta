// Machines for `fronta.machines.cloudflare`: a small virtual machine for each key.
//
// Only /work stays. It is saved to the bucket FILES after the last command, and again before the
// machine stops. The settings are in wrangler.jsonc.
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";

const PART = 8 << 20; // of an upload to R2; all parts but the last have the same size
const MAX_BODY = 34 << 20; // 32 MiB of stdin and the command; an object has 128 MB of memory
const COPY_S = "600"; // for one copy of /work, to the bucket or back
const FLOOD = 64 << 20; // a command that writes this much more than `max_output` is stopped
const COMMAND = 'sh -c "$1" 2>&1; echo $? >&2'; // stderr has only the exit code
const CA = "/tmp/ca.pem";
const ENV = {
  HOME: "/work", PATH: "/work/.local/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
  SSL_CERT_FILE: CA, REQUESTS_CA_BUNDLE: CA, CURL_CA_BUNDLE: CA, PIP_CERT: CA, GIT_SSL_CAINFO: CA, NODE_EXTRA_CA_CERTS: CA,
};

export default {
  async fetch(request, env) {
    if (!env.TOKEN || !same(request.headers.get("authorization") ?? "", `Bearer ${env.TOKEN}`)) {
      return new Response("wrong token", { status: 401 });
    }
    const key = new URL(request.url).pathname.match(/^\/v1\/machines\/([A-Za-z0-9][A-Za-z0-9_-]{0,99})$/)?.[1];
    if (!key || !["POST", "DELETE"].includes(request.method)) return new Response("not found", { status: 404 });
    const machines = env.JURISDICTION ? env.MACHINE.jurisdiction(env.JURISDICTION) : env.MACHINE;
    return machines.getByName(key).fetch(request);
  },
};

function same(a, b) {
  const [x, y] = [a, b].map((text) => new TextEncoder().encode(text));
  return x.byteLength === y.byteLength && crypto.subtle.timingSafeEqual(x, y);
}

/** The requests of a machine to a host of the list. All others have no address and no route. */
export class Allowed extends WorkerEntrypoint {
  fetch(request) {
    const { hostname } = new URL(request.url); // from the Host header, which can differ from the TLS name
    const allowed = this.env.HOSTS.some((h) => (h.startsWith("*.") ? hostname.endsWith(h.slice(1)) : hostname === h));
    if (!allowed) return new Response(`${hostname} is not on the list HOSTS`, { status: 403 });
    return fetch(new Request(request, { redirect: "manual" })); // the target can be another host
  }
}

export class Machine extends DurableObject {
  running = 0; // commands
  starting = null;
  saving = null;
  stopping = null;

  constructor(ctx, env) {
    super(ctx, env);
    // This object starts again at each deployment and after a quiet time; the machine goes on.
    if (ctx.container.running) ctx.blockConcurrencyWhile(() => this.keep());
  }

  async fetch(request) {
    try {
      if (request.method === "DELETE") {
        await this.delete();
        return new Response("deleted");
      }
      return await this.run(request);
    } catch (error) {
      console.error(error);
      return new Response(String(error), { status: 503 });
    }
  }

  /** The body is one line of JSON, then the stdin of the command. */
  async run(request) {
    if (Number(request.headers.get("content-length") ?? Infinity) > MAX_BODY) return new Response("too much", { status: 413 });
    const body = new Uint8Array(await request.arrayBuffer()), end = body.indexOf(10);
    const options = JSON.parse(new TextDecoder().decode(body.subarray(0, end)));
    const { readable, writable } = new TransformStream();
    this.ctx.waitUntil(this.report(options, body.subarray(end + 1), writable.getWriter(), request.signal));
    return new Response(readable, { headers: { "content-type": "application/x-ndjson" } });
  }

  /** One JSON object in each line: {output}, then {exit_code, truncated} or {error}. {}: still there. */
  async report({ command, timeout_s, max_output }, stdin, writer, signal) {
    this.running++; // from here on, the alarm does not stop the machine
    let process, output, life, overdue, due = Infinity, stopped = false, ended = false;
    let endRead = null, quiet = 0, late = 0, cut = false; // `endRead`: while it waits for output
    const stop = () => {
      if (!stopped) try { process?.kill(); } catch { /* it has ended */ }
      stopped = true;
    };
    const send = (event) => writer.write(new TextEncoder().encode(JSON.stringify(event) + "\n"));
    try {
      signal.addEventListener("abort", stop);
      life = setInterval(() => {
        send({}).catch(stop); // fails if the client has gone
        if (Date.now() > due) overdue(); // a program that left the command's process group goes on
        // A program in the background can hold the output open after the end of the command. The
        // call then ends after a second of silence, or after 10 seconds.
        if (ended && ((endRead && ++quiet > 1) || ++late > 10)) {
          cut = true;
          endRead?.();
        }
      }, 1000);
      const container = await this.ready();
      await this.ctx.storage.put({ changed: true, used: Date.now() });
      if (stopped) return;
      process = await container.exec(["timeout", "-k", "5", String(timeout_s), "sh", "-c", COMMAND, "sh", command],
        { cwd: "/work", user: "1000:1000", env: ENV, stdin: new Response(stdin).body });
      if (stopped) process.kill();
      output = process.stdout.getReader();
      due = Date.now() + (timeout_s + 8) * 1000;
      const code = Promise.race([exitCode(process), new Promise((resolve) => { overdue = () => resolve(124); })]);
      code.catch(() => {}).then(() => { ended = stopped = true; });
      let left = max_output;
      while (!cut) {
        const { done, value } = await new Promise((resolve, reject) => {
          endRead = () => resolve({ done: true });
          output.read().then(resolve, reject);
        });
        if (done) break;
        endRead = null; // the client can be slow to take it: that is not silence
        quiet = 0;
        if (left > 0) await send({ output: value.subarray(0, left).toBase64() });
        left -= value.byteLength;
        if (left < -FLOOD) {
          stop();
          await output.cancel().catch(() => {});
          return await send({ exit_code: 137, truncated: true }); // killed
        }
      }
      await send({ exit_code: await code, truncated: left < 0 || late > 10 });
    } catch (error) {
      if (!stopped) console.error(error); // else the client has gone
      stop();
      await send({ error: process ? `the command can have run: ${error}` : `it does not start: ${error}` }).catch(() => {});
    } finally {
      clearInterval(life);
      await writer.close().catch(() => {});
      await this.finished();
    }
  }

  async finished() {
    this.running--;
    await this.ctx.storage.put("used", Date.now());
    await this.ctx.storage.setAlarm(Date.now() + this.env.SAVE_S * 1000);
  }

  async ready() {
    // A copy must not see changes, and never the empty folder of the next machine.
    while (this.saving || this.stopping) await (this.saving ?? this.stopping).catch(() => {});
    if (this.ctx.container.running && !this.starting && !(await this.ctx.storage.get("complete"))) {
      await this.stop(); // this object ended while the machine got its files
    }
    if (this.starting || !this.ctx.container.running) {
      await (this.starting ??= this.bounded(this.start()).finally(() => { this.starting = null; }));
    }
    return this.ctx.container;
  }

  async start() {
    const { container, storage } = this.ctx;
    await storage.put("complete", false);
    for (const host of this.env.HOSTS) await container.interceptOutboundHttps(host, this.ctx.exports.Allowed);
    container.start({ image: container.images.machine, instance: this.env.INSTANCE, enableInternet: false,
      entrypoint: ["sh", "-c", "while :; do sleep 3600 & wait; done"] }); // `wait` also clears ended programs away
    try {
      await this.keep();
      await this.root(["sh", "-c", `cat /etc/ssl/certs/ca-certificates.crt /etc/cloudflare/certs/*.crt > ${CA}; chmod 644 ${CA}`]);
      const saved = await storage.get("saved");
      if (saved) {
        const file = await this.env.FILES.get(saved);
        if (!file) throw new Error(`the files of this machine are not in the bucket: ${saved}`);
        await this.root(["tar", "-C", "/work", "--numeric-owner", "-xpzf", "-"], file.body);
      }
      await storage.put("complete", true);
    } catch (error) {
      await container.destroy(); // without its files it must not run, and must not be saved
      throw error;
    }
  }

  async root(argv, stdin) {
    const process = await this.ctx.container.exec(["timeout", COPY_S, ...argv], { user: "0:0", stdin, stderr: "combined" });
    const { exitCode, stdout } = await process.output();
    if (exitCode !== 0) throw new Error(`${argv[0]}: exit code ${exitCode} ${new TextDecoder().decode(stdout).slice(-500)}`);
  }

  /** A copy that hangs would hold up all commands: then this object starts again, the machine goes on. */
  async bounded(copying) {
    const limit = setTimeout(() => this.ctx.abort("a copy hangs"), 700_000);
    try { return await copying; } finally { clearTimeout(limit); }
  }

  /** Cloudflare stops a machine this long after the last use of this object. The alarm comes before. */
  keep() { return this.ctx.container.setInactivityTimeout((this.env.IDLE_S + this.env.SAVE_S + 600) * 1000); }

  async alarm() {
    try {
      if (!this.ctx.container.running || this.starting || this.stopping) return;
      const { used, changed, complete } = Object.fromEntries(await this.ctx.storage.get(["used", "changed", "complete"]));
      const idle = Date.now() - used >= this.env.IDLE_S * 1000;
      // Programs in the background can change files after the last command: copy before each stop.
      if (complete && !this.running && (changed || idle)) await (this.saving = this.bounded(this.save())).finally(() => { this.saving = null; });
      if (idle && !this.running) return await this.stop();
      await this.ctx.storage.setAlarm(this.running || idle ? Date.now() + this.env.SAVE_S * 1000 : used + this.env.IDLE_S * 1000);
    } catch (error) {
      console.error("not saved, the machine goes on", error);
      await this.keep();
      await this.ctx.storage.setAlarm(Date.now() + 60_000);
    }
  }

  stop() { return (this.stopping ??= this.ctx.container.destroy().finally(() => { this.stopping = null; })); }

  async save() {
    const { container, storage } = this.ctx, name = `${this.ctx.id}/${crypto.randomUUID()}.tgz`;
    await storage.put("changed", false); // a command from now on sets it again
    const upload = await this.env.FILES.createMultipartUpload(name);
    try {
      await this.signal("STOP");
      const tar = await container.exec(["timeout", COPY_S, "tar", "-C", "/work", "--numeric-owner", "-I", "gzip -1", "-cf", "-", "."],
        { user: "0:0", stderr: "ignore" });
      const parts = [];
      for await (const part of inParts(tar.stdout)) parts.push(await upload.uploadPart(parts.length + 1, part));
      const code = await tar.exitCode;
      if (code !== 0) throw new Error(`tar: exit code ${code}`);
      await upload.complete(parts);
    } catch (error) {
      await storage.put("changed", true);
      await upload.abort().catch(() => {}); // else R2 deletes the parts after 7 days
      throw error;
    } finally {
      await this.signal("CONT").catch((error) => console.error("the programs in the background stand still", error));
    }
    const before = await storage.get("saved");
    await storage.put("saved", name);
    if (before) await this.env.FILES.delete(before); // only the copy that this one replaces
  }

  /** To all programs in the background, if there are any: no command runs during a copy. */
  async signal(name) {
    const process = await this.ctx.container.exec(["sh", "-c", `kill -s ${name} -- -1 || true`], { user: "1000:1000", stderr: "ignore" });
    if (await process.exitCode !== 0) throw new Error(`no ${name} for the programs in the background`);
  }

  async delete() {
    await this.starting?.catch(() => {});
    await this.saving?.catch(() => {});
    if (this.ctx.container.running) await this.stop();
    const prefix = `${this.ctx.id}/`;
    for (let page; !page || page.truncated;) {
      page = await this.env.FILES.list({ prefix, cursor: page?.cursor });
      if (page.objects.length) await this.env.FILES.delete(page.objects.map((object) => object.key));
    }
    await this.ctx.storage.deleteAlarm();
    await this.ctx.storage.deleteAll();
  }
}

/** `process.exitCode` waits for all programs that hold the output, also in the background. */
async function exitCode(process) {
  const { value } = await process.stderr.getReader().read();
  const code = parseInt(new TextDecoder().decode(value));
  return Number.isInteger(code) ? code : process.exitCode; // without it, the shell was killed
}

async function* inParts(stream) {
  let waiting = [], size = 0;
  for await (const chunk of stream) {
    waiting.push(chunk);
    size += chunk.byteLength;
    while (size >= PART) {
      const all = joined(waiting);
      yield all.slice(0, PART);
      waiting = [all.slice(PART)];
      size -= PART;
    }
  }
  if (size) yield joined(waiting);
}

function joined(chunks) {
  const all = new Uint8Array(chunks.reduce((sum, chunk) => sum + chunk.byteLength, 0));
  let at = 0;
  for (const chunk of chunks) { all.set(chunk, at); at += chunk.byteLength; }
  return all;
}
