import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { MicrophoneIcon, StopIcon } from "@phosphor-icons/react";
import { IconButton, useLanguage } from "./ui";
import {
  maxSamples,
  queueClips,
  sampleRate,
  segmentAudio,
  wav16,
} from "./dictation-audio";
import type { Preview } from "./dictation-audio";
import type { Api } from "./transport/wire";

export type Dictation = {
  transcribe: (
    wav: string,
    reference: Api["DictationReference"],
    signal: AbortSignal,
  ) => Promise<Api["DictationResponse"]>;
  incremental?: {
    chunk: (wav: string, signal: AbortSignal) => Promise<string>;
    finalize: (
      text: string,
      reference: Api["DictationReference"],
      signal: AbortSignal,
    ) => Promise<Api["DictationResponse"]>;
  };
};
type Capture = {
  reference: Api["DictationReference"];
  insert: (text: string) => void;
};
type Recording = {
  cancel: AbortController;
  finish: () => void;
  retry?: () => void;
};
type Phase = "starting" | "recording" | "stopped" | "finalizing";

export function Mic({
  disabled,
  dictate,
  capture,
  fail,
}: {
  disabled: boolean;
  dictate: Dictation;
  capture: () => Capture;
  fail: (message: string) => void;
}) {
  const t = useLanguage();
  const [phase, setPhase] = useState<Phase>();
  const [preview, setPreview] = useState<Preview>();
  const session = useRef<Recording | undefined>(undefined);
  const panel = useRef<HTMLDivElement>(null);
  const follow = useRef(true);
  useEffect(
    () => () => {
      session.current?.cancel.abort();
      session.current = undefined;
    },
    [],
  );
  useLayoutEffect(() => {
    const node = panel.current;
    if (node && follow.current) node.scrollTop = node.scrollHeight;
  }, [preview?.text]);

  function clear() {
    const old = session.current;
    session.current = undefined;
    old?.cancel.abort();
    setPhase(undefined);
    setPreview(undefined);
  }

  async function start() {
    if (session.current) return;
    fail("");
    const cancel = new AbortController();
    const signal = cancel.signal;
    let context: AudioContext | undefined, stream: MediaStream | undefined;
    let worklet: AudioWorkletNode | undefined,
      input: MediaStreamAudioSourceNode | undefined;
    const release = () => {
      if (worklet) {
        worklet.port.onmessage = null;
        worklet.disconnect();
      }
      input?.disconnect();
      worklet = input = undefined;
      stream?.getTracks().forEach((track) => track.stop());
      stream = undefined;
      if (context && context.state !== "closed") void context.close();
      context = undefined;
    };
    const recording: Recording = { cancel, finish: () => {} };
    session.current = recording;
    signal.addEventListener("abort", release, { once: true });
    setPhase("starting");
    follow.current = true;
    try {
      const saved = capture();
      const incremental = dictate.incremental;
      let stopped = false,
        finalizing = false;
      async function finish(generate: () => Promise<Api["DictationResponse"]>) {
        if (signal.aborted || finalizing) return;
        finalizing = true;
        setPhase("finalizing");
        try {
          const response = await generate();
          if (signal.aborted) return;
          if (response.text) saved.insert(response.text);
          if (response.warning)
            fail(
              t(
                "Cleanup failed; inserted the raw transcript.",
                "润色失败，已插入原始转录。",
              ),
            );
        } catch (error) {
          if (!signal.aborted) fail(String(error));
        } finally {
          if (!signal.aborted) clear();
        }
      }
      function update(snapshot: Preview) {
        setPreview(snapshot);
        if (!stopped || snapshot.busy || snapshot.failed || !incremental)
          return;
        const text = snapshot.text;
        if (!text) clear();
        else
          void finish(() =>
            incremental.finalize(text, saved.reference, signal),
          );
      }
      const clips =
        incremental && queueClips(signal, incremental.chunk, update);
      const vad = clips && segmentAudio(clips.add);
      const samples: Float32Array[] = [];
      let length = 0;
      recording.retry = clips ? clips.retry : undefined;
      recording.finish = () => {
        if (stopped || signal.aborted) return;
        release();
        if (vad && clips) {
          vad.flush();
          stopped = true;
          setPhase("stopped");
          update(clips.snapshot());
        } else if (length > 0) {
          stopped = true;
          void finish(() =>
            dictate.transcribe(wav16(samples), saved.reference, signal),
          );
        } else clear();
      };
      stream = await navigator.mediaDevices.getUserMedia({ audio: true });
      if (signal.aborted) {
        release();
        return;
      }
      context = new AudioContext({ sampleRate });
      await context.audioWorklet.addModule("/dictation-recorder.js");
      if (signal.aborted) return;
      worklet = new AudioWorkletNode(context, "owl-dictation");
      input = context.createMediaStreamSource(stream);
      worklet.port.onmessage = ({ data }: MessageEvent<Float32Array>) => {
        if (signal.aborted || stopped) return;
        if (vad) vad.push(data);
        else samples.push(data);
        length += data.length;
        if (length >= maxSamples) recording.finish();
      };
      input.connect(worklet);
      worklet.connect(context.destination);
      setPhase("recording");
    } catch (error) {
      if (!signal.aborted) {
        fail(String(error));
        clear();
      }
    }
  }

  const recording = phase === "recording";
  return (
    <>
      {preview && (preview.text || preview.busy || preview.failed) && (
        <div className="dictation-preview">
          <div
            ref={panel}
            className="dictation-text"
            role="region"
            aria-label={t("Private transcript preview", "私密转录预览")}
            tabIndex={0}
            onScroll={(event) => {
              const node = event.currentTarget;
              follow.current =
                node.scrollHeight - node.clientHeight - node.scrollTop < 12;
            }}
          >
            {preview.text}
          </div>
          <div className="row">
            {preview.busy && (
              <small role="status">{t("Transcribing…", "正在转录…")}</small>
            )}
            {preview.failed && (
              <button onClick={() => session.current?.retry?.()}>
                {t("Retry failed clips", "重试失败的片段")}
              </button>
            )}
            {recording && preview.text && (
              <button onClick={() => session.current?.finish()}>
                {t("Add to chat", "加入对话")}
              </button>
            )}
          </div>
        </div>
      )}
      {phase && (
        <button onClick={clear}>{t("Cancel dictation", "取消听写")}</button>
      )}
      {phase === "finalizing" && (
        <small role="status">
          {t("Finishing dictation…", "正在完成听写…")}
        </small>
      )}
      <IconButton
        label={
          recording ? t("Stop dictation", "停止听写") : t("Dictate", "语音听写")
        }
        disabled={recording ? false : disabled || Boolean(phase)}
        aria-pressed={recording}
        onClick={
          recording ? () => session.current?.finish() : () => void start()
        }
      >
        {recording ? <StopIcon /> : <MicrophoneIcon />}
      </IconButton>
    </>
  );
}
