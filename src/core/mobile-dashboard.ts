interface Card {
  id: string;
  goal: string;
  status: string;
  next: string;
  waiting: string;
  updatedAt: string;
  closedAt?: string;
}

interface Activity {
  id: string;
  at: number;
  title: string;
  source: string;
  cardId?: string;
}

interface Source {
  id: string;
  label: string;
  status: string;
  recent?: { ref: string; at: string; kind: string; title?: string; text: string }[];
  recentError?: string;
}

interface Browser {
  running: boolean;
  active: boolean;
  waiting: boolean;
  paused: boolean;
  takenOver: boolean;
  tasks?: { taskId: string; windowId: string }[];
  title?: string;
  step?: number;
}

export interface MobileDashboardServices {
  agentmsg?: {
    openCards(): Card[];
    closedCards(limit: number): Card[];
    recentActivity(options: { from: number; limit: number }): Activity[];
  };
  sense?: { list(since: string): Promise<Source[]> };
  browser?: { status(): Promise<Browser> };
}

export async function loadMobileDashboard({ agentmsg, sense, browser }: MobileDashboardServices, now = Date.now()) {
  const since = now - 7 * 86_400_000;
  const [cards, activity, sources, browserState] = await Promise.allSettled([
    Promise.resolve().then(() => agentmsg && [
      ...agentmsg.openCards(),
      ...agentmsg.closedCards(100).filter(card => Date.parse(card.closedAt ?? "") >= since),
    ].map(({ id, goal, status, next, waiting, updatedAt, closedAt }) =>
      ({ id, goal, status, next, waiting, updatedAt, closedAt }))),
    Promise.resolve().then(() => agentmsg?.recentActivity({ from: since, limit: 100 })
      .map(({ id, at, title, source, cardId }) => ({ id, at, title, source, cardId }))),
    sense?.list(new Date(since).toISOString()).then(rows => rows.map(({ id, label, status, recent, recentError }) => ({
      id, label, status, recentError,
      recent: recent?.map(({ ref, at, kind, text, title }) => ({ id: ref, at, kind, title: title || text })),
    }))),
    browser?.status().then(({ active, running, title, waiting, paused, takenOver, step }) => ({
      active, running, title, waiting, paused, takenOver, step,
    })),
  ]);
  const value = <T>(result: PromiseSettledResult<T>): T | null =>
    result.status === "fulfilled" ? result.value ?? null : null;
  return {
    at: new Date(now).toISOString(),
    cards: value(cards),
    activity: value(activity),
    sources: value(sources),
    browser: value(browserState),
  };
}
