import type { OpenCodeClient } from "@opencode/client"
import type { CredentialApi, ExperimentalGenerateApi, PluginApi } from "@opencode/client/promise/api"
import type { Location } from "@opencode/schema/location"
import type { PluginOptions } from "../options.js"
import type { App } from "../app.js"
import type { AgentDomain } from "./agent.js"
import type { ExperimentalArtifactDomain } from "./artifact.js"
import type { AISDKDomain } from "./aisdk.js"
import type { CommandDomain } from "./command.js"
import type { EventDomain } from "./event.js"
import type { IntegrationDomain } from "./integration.js"
import type { MCPDomain } from "./mcp.js"
import type { ExperimentalModelDomain, ExperimentalVariantDomain, ModelDomain } from "./model.js"
import type { Session } from "@opencode/schema/session"
import type { PermissionDomain } from "./permission.js"
import type { ProviderDomain } from "./provider.js"
import type { ExperimentalPushDomain } from "./push.js"
import type { ReferenceDomain } from "./reference.js"
import type { RpcDomain } from "./rpc.js"
import type { ExperimentalSessionDomain, SessionDomain } from "./session.js"
import type { ShellDomain } from "./shell.js"
import type { ExperimentalSkillDomain, SkillDomain } from "./skill.js"
import type { StorageDomain } from "./storage.js"
import type { ToolDomain } from "./tool.js"
import type { VcsDomain } from "./vcs.js"
import type { WebSearchDomain } from "./websearch.js"
import type { WorktreeDomain } from "./worktree.js"
import type { SubagentDomain } from "./subagent.js"

export interface Context {
  readonly app: App
  readonly location: Location.Info
  readonly options: PluginOptions
  readonly agent: AgentDomain
  readonly aisdk: AISDKDomain
  readonly command: CommandDomain
  readonly credential: Pick<CredentialApi, "activate">
  readonly event: EventDomain
  readonly experimental: {
    readonly skill: ExperimentalSkillDomain
    readonly formatter: { readonly file: (input: { readonly sessionID: Session.ID; readonly filepath: string }) => Promise<boolean> }
    readonly variant: ExperimentalVariantDomain
    readonly model: ExperimentalModelDomain
    readonly subagent: SubagentDomain
    readonly session: ExperimentalSessionDomain
    readonly terminal: Pick<OpenCodeClient["experimental"]["persistentPty"], "read">
    /**
     * Stateless generation with a model and a prompt: no session, history or tools. Video jobs and streamed speech are
     * server-only for now.
     */
    readonly generate: Omit<ExperimentalGenerateApi, "video" | "speech">
    readonly artifact: ExperimentalArtifactDomain
    /** Create, list and delete automations. Creation fails while automations are off where they would run. */
    readonly automation: Pick<OpenCodeClient["experimental"]["automation"], "create" | "list" | "delete">
    /** Send phone notifications, and edit or drop them before they are sent. */
    readonly push: ExperimentalPushDomain
  }
  readonly integration: IntegrationDomain
  readonly mcp: MCPDomain
  /** Every stored message of a Session, filterable by type; unlike `session.context`, compaction does not cut it. */
  readonly message: Pick<OpenCodeClient["message"], "list">
  readonly model: ModelDomain
  /** @deprecated Use `experimental.generate.text`. */
  readonly generate: Pick<ExperimentalGenerateApi, "text">
  readonly permission: PermissionDomain
  readonly plugin: Pick<PluginApi, "list">
  readonly provider: ProviderDomain
  readonly reference: ReferenceDomain
  readonly rpc: RpcDomain
  readonly session: SessionDomain
  readonly shell: ShellDomain
  readonly skill: SkillDomain
  readonly storage: StorageDomain
  readonly tool: ToolDomain
  readonly vcs: VcsDomain
  readonly websearch: WebSearchDomain
  readonly worktree: WorktreeDomain
}

export type Cleanup = () => Promise<void> | void

export interface Plugin {
  readonly id: string
  readonly setup: (context: Context) => Promise<Cleanup | void> | Cleanup | void
}

export function define(plugin: Plugin) {
  return plugin
}
