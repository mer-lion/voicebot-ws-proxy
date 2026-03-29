import { WebSocketServer, WebSocket } from "ws";
import { createClient } from "@supabase/supabase-js";
import { config } from "dotenv";
import { IncomingMessage } from "http";

config();

const GEMINI_WS_URL = "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent";
const GEMINI_MODEL = "models/gemini-3.1-flash-live-preview";
const PORT = parseInt(process.env.PORT || process.env.WS_PORT || "8080");

const supabase = createClient(
  process.env.SUPABASE_URL!,
  process.env.SUPABASE_SERVICE_KEY!
);

interface WidgetConfig {
  voice: string;
  theme: string;
  language: string;
  system_prompt: string;
  position: string;
  allowed_domains: string[];
  read_page_content: boolean;
}

async function validateKeyAndGetConfig(apiKey: string): Promise<{ keyId: string; config: WidgetConfig } | null> {
  const { data: key } = await supabase
    .from("api_keys")
    .select("id, active")
    .eq("key", apiKey)
    .single();

  if (!key || !key.active) return null;

  const { data: widgetConfig } = await supabase
    .from("widget_configs")
    .select("*")
    .eq("api_key_id", key.id)
    .single();

  if (!widgetConfig) return null;

  return { keyId: key.id, config: widgetConfig };
}

function checkDomain(allowedDomains: string[], origin: string | undefined): boolean {
  if (!allowedDomains || allowedDomains.length === 0) return true;
  if (!origin) return false;
  try {
    const hostname = new URL(origin).hostname;
    return allowedDomains.some((d) => hostname === d || hostname.endsWith("." + d));
  } catch {
    return false;
  }
}

function buildSetupMessage(cfg: WidgetConfig): string {
  return JSON.stringify({
    setup: {
      model: GEMINI_MODEL,
      generationConfig: {
        responseModalities: ["AUDIO"],
        speechConfig: {
          voiceConfig: {
            prebuiltVoiceConfig: { voiceName: cfg.voice || "Kore" },
          },
        },
      },
      systemInstruction: {
        parts: [{ text: cfg.system_prompt || "Sen bir yardımcı asistansın." }],
      },
      inputAudioTranscription: {},
      outputAudioTranscription: {},
      realtimeInputConfig: {
        automaticActivityDetection: {
          disabled: false,
          startOfSpeechSensitivity: "START_SENSITIVITY_HIGH",
          endOfSpeechSensitivity: "END_SENSITIVITY_HIGH",
          silenceDurationMs: 500,
        },
        activityHandling: "START_OF_ACTIVITY_INTERRUPTS",
      },
    },
  });
}

async function logUsage(keyId: string, durationMs: number, domain: string | null) {
  await supabase.from("usage_logs").insert({
    api_key_id: keyId,
    session_duration_ms: durationMs,
    domain: domain,
  });
}

const wss = new WebSocketServer({ port: PORT });

wss.on("connection", async (clientWs: WebSocket, req: IncomingMessage) => {
  const url = new URL(req.url || "/", `http://localhost:${PORT}`);
  const apiKey = url.searchParams.get("key");
  const origin = req.headers.origin || null;

  if (!apiKey) {
    clientWs.close(4001, "Missing API key");
    return;
  }

  const result = await validateKeyAndGetConfig(apiKey);
  if (!result) {
    clientWs.close(4002, "Invalid or inactive API key");
    return;
  }

  const { keyId, config: cfg } = result;

  if (!checkDomain(cfg.allowed_domains, origin || undefined)) {
    clientWs.close(4003, "Domain not allowed");
    return;
  }

  const geminiUrl = `${GEMINI_WS_URL}?key=${process.env.GEMINI_API_KEY}`;
  const geminiWs = new WebSocket(geminiUrl);
  const startTime = Date.now();

  geminiWs.on("open", () => {
    geminiWs.send(buildSetupMessage(cfg));
    console.log(`[${keyId.slice(0, 8)}] Connected to Gemini (origin: ${origin})`);
  });

  geminiWs.on("message", (data) => {
    if (clientWs.readyState === WebSocket.OPEN) {
      clientWs.send(data);
    }
  });

  clientWs.on("message", (data) => {
    if (geminiWs.readyState === WebSocket.OPEN) {
      const str = data.toString();
      try {
        const msg = JSON.parse(str);
        if (msg.setup) return;
      } catch {}
      geminiWs.send(data);
    }
  });

  clientWs.on("close", () => {
    const duration = Date.now() - startTime;
    console.log(`[${keyId.slice(0, 8)}] Client disconnected (${Math.round(duration / 1000)}s)`);
    geminiWs.close();
    logUsage(keyId, duration, origin);
  });

  clientWs.on("error", () => {
    geminiWs.close();
  });

  geminiWs.on("close", () => {
    if (clientWs.readyState === WebSocket.OPEN) {
      clientWs.close(1000, "Gemini session ended");
    }
  });

  geminiWs.on("error", () => {
    if (clientWs.readyState === WebSocket.OPEN) {
      clientWs.close(4004, "Gemini connection error");
    }
  });
});

console.log(`VoiceBot WS Proxy running on ws://localhost:${PORT}`);
