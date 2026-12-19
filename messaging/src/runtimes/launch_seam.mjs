// The seam between core and the optional named-agent launchers. Core asks here
// how to start an endpoint that carries an agent name and how to wake a Copilot
// endpoint; with no integration listed it starts the runtime's own command and
// never wakes Copilot. To build without a launcher, empty INTEGRATIONS.
//   launchWrapper({record, agentName, args}) -> {command, args}
//   wakeVehicle: {canWake(mode), buildResume({agentName, sessionId, mode, prompt}), buildSpawn({agentName, prompt})}

import { ACADEMY_LAUNCH } from "../integrations/academy_launch.mjs";

const INTEGRATIONS = Object.freeze([ACADEMY_LAUNCH]);

/** The command and args that start `record`, wrapped when the endpoint carries an agent name. */
export function launchCommand(record, agentName, args) {
  const launcher = agentName
    ? INTEGRATIONS.find((integration) => integration.launchWrapper)
    : null;
  return launcher
    ? launcher.launchWrapper({ record, agentName, args })
    : { command: record.command, args };
}

/** The Copilot wake vehicle, or null: then a Copilot endpoint is never woken by the daemon. */
export function copilotWakeVehicle() {
  return (
    INTEGRATIONS.find((integration) => integration.wakeVehicle)?.wakeVehicle ??
    null
  );
}
