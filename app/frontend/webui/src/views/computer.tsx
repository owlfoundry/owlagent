import { useEffect, useRef, useState, useSyncExternalStore } from "react";
import { Link } from "react-router";
import { api, refresh, useData } from "../transport/owner";
import { idPath, result, socket, Store } from "../transport/wire";
import { Action, State, useLanguage, statusLabel } from "../ui";
type Point = { x: number; y: number };
type Overlay = {
  ttl_ms: number;
  virtual_cursor?: Point;
  items: (
    | { type: "point"; at: Point }
    | { type: "label"; at: Point; text: string }
    | { type: "box" | "ellipse" | "arrow"; from: Point; to: Point }
  )[];
};
class ComputerClient extends Store<{
  state: string;
  live: boolean;
  text: string;
}> {
  private ws?: WebSocket;
  private frame?: ImageBitmap;
  private overlay?: Overlay;
  private expiry = 0;
  private audio?: AudioContext;
  private playhead = 0;
  private sequence = 0;
  private response?: string;
  constructor() {
    super({ state: "", live: false, text: "" });
  }
  close = () => {
    this.ws?.close();
    this.ws = undefined;
    this.frame?.close();
    this.frame = undefined;
    this.overlay = undefined;
    clearTimeout(this.expiry);
    void this.audio?.close();
    this.audio = undefined;
    this.playhead = 0;
  };
  send(value: object) {
    if (this.ws?.readyState === 1) this.ws.send(JSON.stringify(value));
  }
  interrupt() {
    if (this.response)
      this.send({ type: "interrupt", response_id: this.response });
    void this.audio?.close();
    this.audio = undefined;
  }
  async start(
    canvas: HTMLCanvasElement,
    mode: string,
    target_id: string,
    audio: boolean,
  ) {
    this.close();
    if (audio) {
      this.audio = new AudioContext();
      await this.audio.resume();
    }
    const ws = socket("/api/v1/computer/ws");
    this.ws = ws;
    ws.binaryType = "arraybuffer";
    this.set({ state: "connecting", live: true, text: "" });
    ws.onopen = () =>
      this.send({ type: "start", target_id, mode, audio_output: audio });
    ws.onclose = () => {
      if (this.ws === ws) {
        this.set({ ...this.read(), state: "disconnected", live: false });
        this.close();
      }
    };
    ws.onmessage = (e) => {
      if (this.ws !== ws) return;
      if (e.data instanceof ArrayBuffer) {
        void this.binary(e.data, canvas, ws).catch(() =>
          this.set({ ...this.read(), state: "invalid_frame" }),
        );
        return;
      }
      const f = JSON.parse(e.data),
        state = this.read();
      if (f.type === "overlay") {
        this.overlay = f.snapshot;
        clearTimeout(this.expiry);
        this.paint(canvas);
        this.expiry = window.setTimeout(() => {
          this.overlay = undefined;
          this.paint(canvas);
        }, f.snapshot.ttl_ms);
      } else if (f.type === "response") this.response = f.response_id;
      else if (f.type === "display" && f.event.type === "TEXT_MESSAGE_CONTENT")
        this.set({
          ...state,
          text: (state.text + f.event.delta).slice(-131072),
        });
      else if (f.type === "stopped") {
        this.set({
          ...state,
          state: f.head ? "saved" : "stopped",
          live: false,
        });
        this.close();
        void refresh("computer");
      } else if (
        ["started", "mode", "error", "delivery_unconfirmed"].includes(f.type)
      )
        this.set({ ...state, state: f.code ?? f.mode ?? f.type });
    };
  }
  private async binary(
    data: ArrayBuffer,
    canvas: HTMLCanvasElement,
    ws: WebSocket,
  ) {
    const view = new DataView(data);
    if (
      view.getUint8(0) === 1 &&
      data.byteLength >= 33 &&
      view.getUint32(1) === 0x45534631 &&
      view.getUint32(29) === data.byteLength - 33
    ) {
      const n = ++this.sequence;
      const image = await createImageBitmap(
        new Blob([data.slice(33)], { type: "image/jpeg" }),
      );
      if (this.ws !== ws || this.sequence !== n) {
        image.close();
        return;
      }
      this.frame?.close();
      this.frame = image;
      this.paint(canvas);
    }
    if (view.getUint8(0) === 2 && this.audio) {
      const a = this.audio,
        count = Math.floor((data.byteLength - 1) / 2);
      if (!count) return;
      const buffer = a.createBuffer(1, count, 24000),
        samples = buffer.getChannelData(0);
      for (let i = 0; i < count; i++)
        samples[i] = view.getInt16(i * 2 + 1, true) / 32768;
      const source = a.createBufferSource();
      source.buffer = buffer;
      source.connect(a.destination);
      const time = Math.max(this.playhead, a.currentTime);
      source.start(time);
      this.playhead = time + buffer.duration;
    }
  }
  private paint(canvas: HTMLCanvasElement) {
    if (!this.frame) return;
    const frame = this.frame,
      ctx = canvas.getContext("2d")!;
    canvas.width = frame.width;
    canvas.height = frame.height;
    ctx.drawImage(frame, 0, 0);
    const xy = (pt: Point): [number, number] => [
      (frame.width * pt.x) / 1000,
      (frame.height * pt.y) / 1000,
    ];
    const dot = (at: Point) => {
      ctx.beginPath();
      ctx.arc(...xy(at), 8, 0, Math.PI * 2);
      ctx.stroke();
    };
    ctx.strokeStyle = ctx.fillStyle = "#15dfb4";
    ctx.lineWidth = 4;
    ctx.font = "bold 18px system-ui";
    for (const item of this.overlay?.items ?? []) {
      if (item.type === "point") dot(item.at);
      else if (item.type === "label") ctx.fillText(item.text, ...xy(item.at));
      else {
        const [x, y] = xy(item.from),
          [u, v] = xy(item.to);
        ctx.beginPath();
        if (item.type === "box") ctx.rect(x, y, u - x, v - y);
        else if (item.type === "ellipse")
          ctx.ellipse(
            (x + u) / 2,
            (y + v) / 2,
            Math.abs(u - x) / 2,
            Math.abs(v - y) / 2,
            0,
            0,
            Math.PI * 2,
          );
        else {
          ctx.moveTo(x, y);
          ctx.lineTo(u, v);
          const theta = Math.atan2(v - y, u - x);
          for (const angle of [theta + 0.55, theta - 0.55]) {
            ctx.moveTo(u, v);
            ctx.lineTo(u - 18 * Math.cos(angle), v - 18 * Math.sin(angle));
          }
        }
        ctx.stroke();
      }
    }
    if (this.overlay?.virtual_cursor) dot(this.overlay.virtual_cursor);
  }
}
export default function Computer() {
  const status = useData("computer", () => api.GET("/api/v1/computer")),
    t = useLanguage(),
    [device, set] = useState(""),
    [screen, select] = useState(""),
    [mode, choose] = useState("guide"),
    [audio, sound] = useState(false),
    [text, type] = useState(""),
    [client] = useState(() => new ComputerClient()),
    canvas = useRef<HTMLCanvasElement>(null),
    state = useSyncExternalStore(client.subscribe, client.read);
  const targets = useData(
    `targets:${device}`,
    () =>
      api.GET("/api/v1/computer/devices/{id}/targets", {
        params: idPath(device),
      }),
    !!device,
  );
  useEffect(() => client.close, [client]);
  const target_id = `${device}#${screen}`;
  return (
    <div className="scroll grow">
      <section className="page">
        <h1>{t("Live Computer", "实时电脑")}</h1>
        <State query={status}>
          {!status.data?.enabled ? (
            <div className="group">
              <p>
                {t(
                  "Choose a realtime model to enable screen guidance.",
                  "选择实时模型以启用屏幕指导。",
                )}
              </p>
              <Link to="/settings/computer">
                {t("Computer settings", "电脑设置")}
              </Link>
            </div>
          ) : (
            <>
              <div className="row wrap">
                <select
                  aria-label={t("Device", "设备")}
                  value={device}
                  onChange={(e) => {
                    set(e.target.value);
                    select("");
                  }}
                >
                  <option value="">{t("Device", "设备")}</option>
                  {status.data.devices.map((d) => (
                    <option key={d}>{d}</option>
                  ))}
                </select>
                <select
                  aria-label={t("Screen", "屏幕")}
                  value={screen}
                  onChange={(e) => select(e.target.value)}
                >
                  <option value="">{t("Display", "显示器")}</option>
                  {targets.data?.targets.map((s) => (
                    <option key={s.target_id} value={s.target_id}>
                      {s.name} · {s.width}×{s.height}
                    </option>
                  ))}
                </select>
                <select
                  aria-label={t("Mode", "模式")}
                  value={mode}
                  onChange={(e) => choose(e.target.value)}
                >
                  <option value="guide">{t("Guide", "指导")}</option>
                  <option value="control">{t("Control", "控制")}</option>
                </select>
                <label>
                  <input
                    type="checkbox"
                    checked={audio}
                    onChange={(e) => sound(e.target.checked)}
                  />
                  {t("Audio", "声音")}
                </label>
              </div>
              <p>
                {mode === "guide"
                  ? t(
                      "Guide shares the screen without granting input.",
                      "指导模式只共享屏幕。",
                    )
                  : t(
                      "Control allows the agent to use the keyboard and mouse.",
                      "控制模式允许智能体使用键盘和鼠标。",
                    )}
              </p>
              <p role="status">{statusLabel(state.state, t)}</p>
              <canvas
                hidden={!state.live}
                aria-label={t("Live screen and annotations", "实时屏幕与标注")}
                ref={canvas}
              />
              {state.live ? (
                <>
                  <button
                    onClick={() =>
                      client.send({ type: "switch", mode, target_id })
                    }
                  >
                    {t("Apply", "应用")}
                  </button>
                  <button onClick={() => client.send({ type: "yield" })}>
                    {t("Yield", "交还控制")}
                  </button>
                  <button onClick={() => client.interrupt()}>
                    {t("Interrupt", "中断")}
                  </button>
                  <button onClick={() => client.send({ type: "stop" })}>
                    {t("Stop", "停止")}
                  </button>
                  <p>{state.text}</p>
                  <textarea
                    aria-label={t("Computer prompt", "电脑操作提示")}
                    value={text}
                    onChange={(e) => type(e.target.value)}
                  />
                  <button onClick={() => client.send({ type: "text", text })}>
                    {t("Send", "发送")}
                  </button>
                </>
              ) : (
                <>
                  <Action
                    className="primary"
                    disabled={
                      !screen ||
                      !targets.data?.observe_ready ||
                      status.data.active
                    }
                    run={() =>
                      client.start(canvas.current!, mode, target_id, audio)
                    }
                  >
                    {t("Start session", "开始会话")}
                  </Action>
                  <Action
                    run={async () => {
                      if (
                        confirm(
                          t(
                            "Clear the computer checkpoint?",
                            "清除电脑会话检查点？",
                          ),
                        )
                      ) {
                        await result(
                          api.POST("/api/v1/computer/clear", {
                            body: {
                              writer_epoch: status.data!.writer_epoch,
                              expected_cut_id: status.data!.cut_id,
                            },
                          }),
                        );
                        await refresh("computer");
                      }
                    }}
                  >
                    {t("Clear", "清除")}
                  </Action>
                </>
              )}
            </>
          )}
        </State>
      </section>
    </div>
  );
}
