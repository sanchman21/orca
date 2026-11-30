import { useEffect, useState } from 'react'
import { useAppStore } from '@/store/index'
import {
  readHostDetectedAgents,
  readThisComputerDetectedAgents
} from '@/components/agent-hook-consent/agent-hook-consent-inventory'
import {
  isAgentHookDecisionInFlight,
  onAgentHookStatusesChanged,
  trackAgentHookDecision
} from '@/components/agent-hook-consent/agent-hook-status-events'
import type { TuiAgent } from '../../../../../../shared/agent-launch/catalog/tui-agent'
import type {
  AgentHookInstallStatus,
  AgentHookTarget
} from '../../../../../../shared/agent-hook-listener/configuration/agent-hook-types'
import {
  isAgentHookInstallFailure,
  isAgentHookTarget,
  type AgentHookConsent
} from '../../../../../../shared/agent-hook-listener/configuration/agent-hook-consent'

export type AgentHookDecision = 'granted' | 'declined'

/** What the Settings › Agents hook rows show and change: this computer, or one paired host. */
export type AgentHookRowsSource = {
  /** Null hides the rows: still loading, hooks off there, or a host too old to report them. */
  agents: readonly AgentHookTarget[] | null
  /** Agents whose config the statuses can see; an approved agent outside it gets hooks on its next start. */
  onDisk: readonly TuiAgent[] | null
  consent: AgentHookConsent | undefined
  /** Null until the first read lands; an unknown status never offers an action. */
  statuses: AgentHookInstallStatus[] | null
  refresh: () => void
  /** The failure detail when installing failed, '' when it failed without one, else null. */
  decide: (agent: AgentHookTarget, decision: AgentHookDecision) => Promise<string | null>
}

export function installFailure(
  statuses: readonly AgentHookInstallStatus[],
  agent: AgentHookTarget,
  decision: AgentHookDecision
): string | null {
  const failed = statuses.find(
    (status) =>
      status.agent === agent &&
      (decision === 'granted' ? isAgentHookInstallFailure(status) : status.state === 'error')
  )
  return failed ? (failed.detail ?? '') : null
}

async function decideOnThisComputer(
  agent: AgentHookTarget,
  decision: AgentHookDecision
): Promise<string | null> {
  try {
    return installFailure(
      await trackAgentHookDecision(() =>
        window.api.agentHookConsent.decide({ agents: [agent], decision })
      ),
      agent,
      decision
    )
  } catch (error) {
    return error instanceof Error ? error.message : String(error)
  }
}

function readLocalStatuses(
  agentsKey: string,
  setStatuses: (statuses: AgentHookInstallStatus[] | null) => void
): void {
  const asked = agentsKey ? agentsKey.split(',') : []
  void window.api.agentHookConsent.statuses(asked).then(setStatuses, () => setStatuses(null))
}

/** This computer: its own CLIs (WSL distros included) and agent configs, through main's consent service. */
export function useLocalAgentHookRows(): AgentHookRowsSource {
  // Select the stored record (a stable reference); the merged list is derived from it.
  const detectedByContext = useAppStore((state) => state.localDetectedAgentIdsByContext)
  const inventory = { localDetectedAgentIdsByContext: detectedByContext }
  const detected = readThisComputerDetectedAgents(inventory)
  const consent = useAppStore((state) => state.settings?.agentHookConsent)
  // By value: settings writes republish a fresh copy of unchanged answers (each read is sync on main).
  const consentKey = JSON.stringify(consent ?? {})
  const ensureNativeDetectedAgents = useAppStore((state) => state.ensureNativeDetectedAgents)
  const [statuses, setStatuses] = useState<AgentHookInstallStatus[] | null>(null)
  const agents = detected?.filter(isAgentHookTarget) ?? null
  // Only detected agents' configs are read (each read is sync on main).
  const agentsKey = (agents ?? []).join(',')
  const refresh = (): void => readLocalStatuses(agentsKey, setStatuses)
  useEffect(() => {
    void ensureNativeDetectedAgents()
  }, [ensureNativeDetectedAgents])
  // Re-read disk whenever an answer lands here, on the card, or from another client.
  // While an answer from here or the card runs, disk isn't final yet; its finish re-reads.
  useEffect(() => {
    if (!isAgentHookDecisionInFlight()) {
      readLocalStatuses(agentsKey, setStatuses)
    }
  }, [consentKey, agentsKey])
  useEffect(
    () => onAgentHookStatusesChanged(() => readLocalStatuses(agentsKey, setStatuses)),
    [agentsKey]
  )
  return {
    agents,
    onDisk: readHostDetectedAgents(inventory),
    consent,
    statuses,
    refresh,
    decide: decideOnThisComputer
  }
}
