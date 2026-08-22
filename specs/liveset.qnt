// GC live-set walk and plan/execute. Safety: nothing fetchably reachable
// from the roots is archived. Missing narinfos (404) contribute no edges.
//
//   quint run specs/liveset.qnt --invariant=safe
//   quint verify specs/liveset.qnt --invariant=safe --inductive-invariant=indInv

module liveset {
  val HASHES = Set("a", "b", "c", "d")
  val PHASES = Set("walk", "planned", "done")

  var refs: str -> Set[str]
  var bucket: Set[str]
  var snapshot: Set[str]
  var roots: Set[str]
  var live: Set[str]
  var frontier: Set[str]
  var planned: Set[str]
  var archived: Set[str]
  var phase: str

  def edges(h: str): Set[str] =
    if (snapshot.contains(h)) refs.get(h) else Set()

  def expand(s: Set[str]): Set[str] =
    s.union(s.map(h => edges(h)).flatten())

  def closureOf(s: Set[str]): Set[str] =
    HASHES.fold(s, (acc, _) => expand(acc))

  action init = {
    nondet r = HASHES.setOfMaps(HASHES.powerset()).oneOf()
    nondet rt = HASHES.powerset().oneOf()
    nondet b = HASHES.powerset().oneOf()
    all {
      refs' = r,
      roots' = rt,
      bucket' = b,
      snapshot' = b,
      live' = Set(),
      frontier' = rt,
      planned' = Set(),
      archived' = Set(),
      phase' = "walk",
    }
  }

  action walkStep = all {
    phase == "walk",
    frontier != Set(),
    nondet h = frontier.oneOf()
    all {
      live' = live.union(Set(h)),
      frontier' = frontier.union(edges(h)).exclude(live.union(Set(h))),
      refs' = refs, bucket' = bucket, snapshot' = snapshot, roots' = roots,
      planned' = planned, archived' = archived, phase' = phase,
    },
  }

  action upload = {
    nondet h = HASHES.oneOf()
    all {
      bucket' = bucket.union(Set(h)),
      refs' = refs, snapshot' = snapshot, roots' = roots, live' = live,
      frontier' = frontier, planned' = planned, archived' = archived,
      phase' = phase,
    }
  }

  action doPlan = all {
    phase == "walk",
    frontier == Set(),
    planned' = snapshot.exclude(live),
    phase' = "planned",
    refs' = refs, bucket' = bucket, snapshot' = snapshot, roots' = roots,
    live' = live, frontier' = frontier, archived' = archived,
  }

  action addRoot = all {
    phase == "walk",
    nondet h = HASHES.oneOf()
    all {
      roots' = roots.union(Set(h)),
      frontier' = frontier.union(Set(h).exclude(live)),
      refs' = refs, bucket' = bucket, snapshot' = snapshot, live' = live,
      planned' = planned, archived' = archived, phase' = phase,
    },
  }

  action executeStep = all {
    phase == "planned",
    planned.exclude(archived) != Set(),
    nondet h = planned.exclude(archived).oneOf()
    all {
      archived' = archived.union(Set(h)),
      refs' = refs, bucket' = bucket, snapshot' = snapshot, roots' = roots,
      live' = live, frontier' = frontier, planned' = planned, phase' = phase,
    },
  }

  action finish = all {
    phase == "planned",
    planned.subseteq(archived),
    phase' = "done",
    refs' = refs, bucket' = bucket, snapshot' = snapshot, roots' = roots,
    live' = live, frontier' = frontier, planned' = planned,
    archived' = archived,
  }

  action restore = all {
    archived != Set(),
    nondet h = archived.oneOf()
    all {
      archived' = archived.exclude(Set(h)),
      bucket' = bucket.union(Set(h)),
      refs' = refs, snapshot' = snapshot, roots' = roots, live' = live,
      frontier' = frontier, planned' = planned, phase' = phase,
    },
  }

  action step = any { walkStep, upload, addRoot, doPlan, executeStep, finish, restore }

  val safe = archived.intersect(closureOf(roots)) == Set()

  // membership form: Apalache uses indInv as init predicate
  val typeOk = and {
    refs.in(HASHES.setOfMaps(HASHES.powerset())),
    roots.in(HASHES.powerset()),
    bucket.in(HASHES.powerset()),
    snapshot.in(HASHES.powerset()),
    live.in(HASHES.powerset()),
    frontier.in(HASHES.powerset()),
    planned.in(HASHES.powerset()),
    archived.in(HASHES.powerset()),
    phase.in(PHASES),
  }

  // roots and edges out of live stay covered, so an empty frontier means the walk is complete
  val walkLemma = and {
    roots.subseteq(live.union(frontier)),
    live.forall(h => edges(h).subseteq(live.union(frontier))),
    phase != "walk" implies frontier == Set(),
    phase != "walk" implies closureOf(roots).subseteq(live),
  }

  val planLemma = and {
    phase == "walk" implies planned == Set(),
    archived.subseteq(planned),
    planned.intersect(closureOf(roots)) == Set(),
  }

  val indInv = and { typeOk, walkLemma, planLemma }
}
