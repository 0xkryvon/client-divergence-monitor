type Head = {
  number: number;
  hash: string;
  state_root: string;
  timestamp: string;
};

type Artifact = {
  kind: string;
  status: "pending" | "captured" | "failed" | "partial";
  file?: string;
  error?: string;
};

type BeaconSnapshot = {
  slot: number;
  root: string;
  state_root: string;
  finalized_epoch: number;
  current_justified_epoch: number;
};

type SideEvidence = {
  client: string;
  head: Head;
  beacon?: BeaconSnapshot;
  artifacts: Artifact[];
};

type Incident = {
  id: string;
  pair: string;
  status: string;
  reason: string;
  started_at: string;
  detected_at: string;
  resolved_at?: string;
  disagreement_window: string;
  left: SideEvidence;
  right: SideEvidence;
  events: { type: string; at: string; reason: string; duration?: string }[];
};

const list = document.querySelector<HTMLUListElement>("#incidents");
const detail = document.querySelector<HTMLElement>("#detail");
const refresh = document.querySelector<HTMLButtonElement>("#refresh");

async function loadIncidents(): Promise<void> {
  if (!list || !detail) return;
  list.replaceChildren();
  detail.textContent = "Loading incidents…";
  try {
    const response = await fetch("/api/incidents");
    if (!response.ok) throw new Error(`Incident API returned ${response.status}`);
    const incidents = (await response.json()) as Incident[];
    list.replaceChildren();
    if (incidents.length === 0) {
      detail.textContent = "No incidents captured yet.";
      return;
    }
    for (const incident of incidents) {
      const item = document.createElement("li");
      const button = document.createElement("button");
      button.type = "button";
      button.textContent = `${incident.status.toUpperCase()} · ${incident.pair} · ${incident.reason} · ${formatTime(incident.started_at)}`;
      button.addEventListener("click", () => renderIncident(incident));
      item.append(button);
      list.append(item);
    }
    const selected = new URLSearchParams(location.search).get("id");
    renderIncident(incidents.find((incident) => incident.id === selected) ?? incidents[0]);
  } catch (error) {
    detail.textContent = `Could not load incidents: ${errorMessage(error)}`;
  }
}

function renderIncident(incident: Incident): void {
  if (!detail) return;
  detail.replaceChildren();
  const title = document.createElement("h2");
  title.textContent = `${incident.pair}: ${incident.reason}`;
  detail.append(title);
  addText(detail, "Status", incident.status);
  addText(detail, "Started", formatTime(incident.started_at));
  addText(detail, "Detected", formatTime(incident.detected_at));
  addText(detail, "Tolerance", incident.disagreement_window);
  if (incident.resolved_at) addText(detail, "Resolved", formatTime(incident.resolved_at));

  const sides = document.createElement("div");
  sides.className = "sides";
  sides.append(renderSide(incident.left, incident.id, "left"), renderSide(incident.right, incident.id, "right"));
  detail.append(sides);

  const timeline = document.createElement("h3");
  timeline.textContent = "Timeline";
  detail.append(timeline);
  const events = document.createElement("ol");
  for (const event of incident.events) {
    const item = document.createElement("li");
    item.textContent = `${formatTime(event.at)} · ${event.type} · ${event.reason}${event.duration ? ` · after ${event.duration}` : ""}`;
    events.append(item);
  }
  detail.append(events);
  history.replaceState(null, "", `?id=${encodeURIComponent(incident.id)}`);
}

function renderSide(side: SideEvidence, incidentID: string, sideKey: "left" | "right"): HTMLElement {
  const section = document.createElement("section");
  const heading = document.createElement("h3");
  heading.textContent = side.client;
  section.append(heading);
  addText(section, "Block", `${side.head.number} · ${side.head.hash}`);
  addText(section, "State root", side.head.state_root);
  if (side.beacon) {
    addText(section, "Beacon slot", `${side.beacon.slot} · ${side.beacon.root}`);
    addText(section, "Beacon state root", side.beacon.state_root);
    addText(section, "Finalized / justified", `${side.beacon.finalized_epoch} / ${side.beacon.current_justified_epoch}`);
  }
  for (const artifact of side.artifacts) {
    const item = document.createElement("p");
    item.className = artifact.error ? "error" : "ok";
    if (artifact.error) {
      item.className = "error";
      if (artifact.file) {
        const link = document.createElement("a");
        link.href = `/api/incidents/${encodeURIComponent(incidentID)}/artifacts/${sideKey}/${encodeURIComponent(artifact.kind)}`;
        link.textContent = `${artifact.kind}: download partial capture`;
        item.append(link, document.createTextNode(` — ${artifact.error}`));
      } else {
        item.textContent = `${artifact.kind}: capture failed — ${artifact.error}`;
      }
    } else if (artifact.status === "pending") {
      item.textContent = `${artifact.kind}: capture pending`;
    } else {
      const link = document.createElement("a");
      link.href = `/api/incidents/${encodeURIComponent(incidentID)}/artifacts/${sideKey}/${encodeURIComponent(artifact.kind)}`;
      link.textContent = `${artifact.kind}: download`;
      item.append(link);
    }
    section.append(item);
  }
  return section;
}

function addText(parent: HTMLElement, label: string, value: string): void {
  const line = document.createElement("p");
  const strong = document.createElement("strong");
  strong.textContent = `${label}: `;
  line.append(strong, document.createTextNode(value));
  parent.append(line);
}

function formatTime(value: string): string {
  return new Date(value).toLocaleString();
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

refresh?.addEventListener("click", () => void loadIncidents());
void loadIncidents();
