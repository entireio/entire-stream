import "claude-code";

declare module "claude-code" {
  interface McpToolInputs {
    "mcp__entire-stream__stream": { action: "start" | "stop" | "status" };
  }
}
