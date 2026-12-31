import { toBase64 } from "./transport/wire.ts";

export const sampleRate = 16_000;
export const maxSamples = 120 * sampleRate;

export function wav16(samples: Float32Array[]) {
  const length = samples.reduce((count, block) => count + block.length, 0);
  const bytes = new Uint8Array(44 + length * 2),
    v = new DataView(bytes.buffer);
  const label = (pos: number, text: string) =>
    bytes.set(new TextEncoder().encode(text), pos);
  label(0, "RIFF");
  v.setUint32(4, bytes.length - 8, true);
  label(8, "WAVEfmt ");
  v.setUint32(16, 16, true);
  v.setUint16(20, 1, true);
  v.setUint16(22, 1, true);
  v.setUint32(24, sampleRate, true);
  v.setUint32(28, 2 * sampleRate, true);
  v.setUint16(32, 2, true);
  v.setUint16(34, 16, true);
  label(36, "data");
  v.setUint32(40, bytes.length - 44, true);
  let offset = 44;
  for (const block of samples) {
    for (const sample of block) {
      v.setInt16(offset, Math.max(-1, Math.min(sample, 1)) * 32767, true);
      offset += 2;
    }
  }
  return toBase64(bytes);
}

// Keep brief pre-roll for consonants, hold short pauses, and cut sustained
// speech at a bounded duration. A silent recording never sends audio.
export function segmentAudio(emit: (audio: Float32Array[]) => void) {
  let blocks: Float32Array[] = [],
    count = 0,
    quiet = 0,
    speech = 0;
  function flush() {
    if (speech >= sampleRate * 0.08) emit(blocks);
    blocks = [];
    count = quiet = speech = 0;
  }
  return {
    push(block: Float32Array) {
      if (!block.length) return;
      const energy = block.reduce((sum, value) => sum + value * value, 0);
      if (energy >= block.length * 0.000064) {
        speech += block.length;
        quiet = 0;
      } else quiet += block.length;
      blocks.push(block);
      count += block.length;
      if (!speech) {
        while (count > sampleRate * 0.2 && blocks.length > 1)
          count -= blocks.shift()!.length;
      } else if (quiet >= sampleRate * 0.65 || count >= sampleRate * 16)
        flush();
    },
    flush,
  };
}

type Clip =
  | { state: "queued" | "sending" | "failed"; pcm: Float32Array[] }
  | { state: "done"; text: string };
export type Preview = { text: string; busy: boolean; failed: boolean };
const unspaced =
  /[\p{Script=Han}\p{Script=Hiragana}\p{Script_Extensions=Katakana}]/u;

export function queueClips(
  signal: AbortSignal,
  upload: (wav: string, signal: AbortSignal) => Promise<string>,
  changed: (preview: Preview) => void,
) {
  const clips: Clip[] = [];
  let sending = 0;
  function snapshot(): Preview {
    let text = "";
    for (const clip of clips) {
      if (clip.state !== "done") break;
      if (!clip.text) continue;
      if (text && !unspaced.test(text.at(-1)!) && !unspaced.test(clip.text[0]))
        text += " ";
      text += clip.text;
    }
    return {
      text,
      busy: sending > 0 || clips.some((clip) => clip.state === "queued"),
      failed: clips.some((clip) => clip.state === "failed"),
    };
  }
  function pump() {
    if (signal.aborted) return;
    for (let i = 0; sending < 2 && i < clips.length; i++) {
      const clip = clips[i];
      if (clip.state !== "queued") continue;
      clip.state = "sending";
      sending++;
      const send = async () => {
        try {
          const text = await upload(wav16(clip.pcm), signal);
          if (!signal.aborted) clips[i] = { state: "done", text: text.trim() };
        } catch {
          clip.state = "failed";
        } finally {
          sending--;
          pump();
        }
      };
      void send();
    }
    changed(snapshot());
  }
  signal.addEventListener(
    "abort",
    () => {
      clips.length = 0;
    },
    { once: true },
  );
  return {
    add(pcm: Float32Array[]) {
      if (signal.aborted) return;
      clips.push({ state: "queued", pcm });
      pump();
    },
    retry() {
      for (const clip of clips)
        if (clip.state === "failed") clip.state = "queued";
      pump();
    },
    snapshot,
  };
}
