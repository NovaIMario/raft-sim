// The nemesis: a schedule of faults for one run, drawn from its seed. Faults are plain data, so a
// failing schedule can be saved, replayed and shrunk to the few faults that matter.
//
//   partition {groups, ...}  servers in different groups can't reach each other; servers in no
//                            group reach everyone (so a lone server can bridge two halves)
//   isolate                  cut off whichever server is leader when it fires
//   heal                     remove every partition
//   crash {node | tag}       stop a server (a tagged crash picks the leader when it fires);
//                            what it wrote to disk survives
//   restart {node | tag}     start it again from its disk
//   bounce {node}            a crash and a restart a few milliseconds apart
//   lossy {p, for}           drop an extra fraction p of messages for a while
//   skew {node, rate}        run one server's clock at rate% of real time
//   heal-all                 the end of the faulty period: everything is repaired

export const NEMESIS_DEFAULTS = {
  gapMin: 250,
  gapMax: 1200,
  kinds: { partition: 3, bridge: 1, isolate: 2, heal: 3, crash: 2, 'crash-leader': 2, bounce: 2, lossy: 1, skew: 1 },
};

export function nemesis(rng, ids, duration, opts = NEMESIS_DEFAULTS) {
  const kinds = Object.entries(opts.kinds).filter(([, w]) => w > 0);
  const total = kinds.reduce((s, [, w]) => s + w, 0);
  const out = [];
  let tag = 0;
  let t = rng.int(opts.gapMin >> 1, opts.gapMax);
  while (total && t < duration - 100) {
    let r = rng.int(1, total);
    let kind = kinds[0][0];
    for (const [k, w] of kinds) {
      r -= w;
      if (r <= 0) {
        kind = k;
        break;
      }
    }
    if (kind === 'partition') {
      const s = rng.shuffle(ids);
      const cut = rng.int(1, ids.length - 1);
      out.push({ at: t, kind: 'partition', groups: [s.slice(0, cut), s.slice(cut)] });
    } else if (kind === 'bridge' && ids.length >= 3) {
      const s = rng.shuffle(ids);
      const mid = s.length >> 1;
      out.push({ at: t, kind: 'partition', groups: [s.slice(0, mid), s.slice(mid + 1)], bridge: s[mid] });
    } else if (kind === 'isolate') {
      out.push({ at: t, kind: 'isolate' });
    } else if (kind === 'heal') {
      out.push({ at: t, kind: 'heal' });
    } else if (kind === 'crash') {
      const node = rng.pick(ids);
      out.push({ at: t, kind: 'crash', node });
      out.push({ at: t + rng.int(30, 1500), kind: 'restart', node });
    } else if (kind === 'crash-leader') {
      tag++;
      out.push({ at: t, kind: 'crash', tag });
      out.push({ at: t + rng.int(30, 1500), kind: 'restart', tag });
    } else if (kind === 'bounce') {
      const node = rng.pick(ids);
      out.push({ at: t, kind: 'crash', node });
      out.push({ at: t + rng.int(5, 60), kind: 'restart', node });
    } else if (kind === 'lossy') {
      out.push({ at: t, kind: 'lossy', p: rng.pick([0.2, 0.35, 0.5]), for: rng.int(200, 1500) });
    } else if (kind === 'skew') {
      out.push({ at: t, kind: 'skew', node: rng.pick(ids), rate: rng.pick([50, 70, 150, 200]) });
    }
    t += rng.int(opts.gapMin, opts.gapMax);
  }
  out.push({ at: duration, kind: 'heal-all' });
  return out.sort((a, b) => a.at - b.at); // stable, so faults at the same time keep their order
}

/** A one-line description of a fault, for the event feed and the bug reports. */
export function describeFault(f, resolved) {
  switch (f.kind) {
    case 'partition':
      return `Network partition: ${f.groups.map(g => `{${g.join(', ')}}`).join(' | ')}${f.bridge ? `, with ${f.bridge} reaching both sides` : ''}`;
    case 'isolate': return resolved ? `Network: ${resolved} (the leader) is cut off from the others` : 'Network: tried to isolate the leader, but there was none';
    case 'heal': return 'Network: partitions healed';
    case 'crash':
      if (resolved) return `${resolved} crashes${f.tag ? ' (it was the leader)' : ''}`;
      return f.tag ? 'Tried to crash the leader, but there was none' : null;
    case 'restart': return resolved ? `${resolved} restarts from its disk` : null;
    case 'lossy': return `Network: ${Math.round(f.p * 100)}% of messages lost for ${f.for} ms`;
    case 'skew': return `${f.node}'s clock runs at ${f.rate}% speed`;
    case 'heal-all': return 'Faults over: network healed, every server running, clocks fixed';
    default: return f.kind;
  }
}
