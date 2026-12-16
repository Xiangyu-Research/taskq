"""Order between instances and file ownership: taskq dag (order; --who: whose output a file is), check's validations."""
from common import under
from flow.model import Flow


def users_of(inst):
    users = {}
    for task in inst.values():
        for dep in task.deps:
            users.setdefault(dep, []).append(task.id)
    return users


def dependency_order(inst):
    """Iterative depth-first traversal in table order. Report back edges with the exact cycle."""
    ordered, path, cycles = {}, {}, []
    for root in inst:
        if root in ordered:
            continue
        stack = [(root, False)]
        while stack:
            key, leaving = stack.pop()
            if leaving:
                del path[key]
                ordered[key] = None
            elif key in path:
                cycles.append(list(path)[path[key]:])
            elif key in inst and key not in ordered:
                path[key] = len(path)
                stack.append((key, True))
                stack.extend((dep, False) for dep in reversed(inst[key].deps))
    return list(ordered), cycles


class Graph:
    def __init__(self, flow: Flow):
        self.flow = flow
        self.inst = flow.instances
        self.users = users_of(self.inst)

    def who(self, path):
        """Path (relative to the data dir) -> (instance id, the output it belongs to); a file shared by several sources -> ([instance ids], that file); nobody's -> (None, None)."""
        p = path.strip("/")
        sh = [i.id for i in self.inst.values() if p in i.shared]
        if sh:
            return sh, p
        best = None
        for i in self.inst.values():
            for o in i.outputs:
                if under(p, o) and (best is None or len(o) > len(best[1])):
                    best = (i.id, o)
        return best or (None, None)

    def order(self):
        return dependency_order(self.inst)[0]

    def _walk(self, seeds, *, upstream=False):
        """Visit each reachable instance once, even when many seeds share dependencies."""
        seen = set(seeds)
        todo = list(seen)
        while todo:
            key = todo.pop()
            if key not in self.inst:
                continue
            neighbors = self.inst[key].deps if upstream else self.users.get(key, ())
            for n in neighbors:
                if n in self.inst and n not in seen:
                    seen.add(n)
                    todo.append(n)
        return seen

    def selection(self, selected):
        """Only the selected tasks and their consumers run. Other prerequisites are observed."""
        active = self._walk(selected)
        return active, self._walk(active, upstream=True)

    def ancestors(self, iid):
        return self._walk((d for d in self.inst[iid].deps if d in self.inst), upstream=True)

    def descendants(self, iid):
        return self._walk(self.users.get(iid, ()))

    def direct(self, iid):
        """Drop edges implied by other ordering (for display)."""
        deps = self.inst[iid].deps
        if len(deps) < 2 and not self.flow.errors:
            return deps
        indirect = (n for d in deps if d in self.inst for n in self.inst[d].deps if n in self.inst)
        via = self._walk(indirect, upstream=True)
        return [d for d in deps if d not in via]

    def dag(self, target=None, dot=False):
        """Ordering upstream and downstream of target (instance id, step name, experiment id; empty = all) -> text (each line "before -> after") or Graphviz."""
        if target:
            hit = [i.id for i in self.inst.values() if target in (i.id, i.rule, i.exp)]
            if not hit:
                return None
            keep = self._walk(hit) | self._walk(hit, upstream=True)
        else:
            keep = set(self.inst)
        order = [n for n in self.order() if n in keep]
        edges = [(d, n) for n in order for d in self.direct(n) if d in keep]
        if dot:
            lines = ["digraph flow {", "  rankdir=LR;"]
            lines += [f'  "{n}";' for n in order if not self.inst[n].deps and n not in self.users]
            lines += [f'  "{a}" -> "{b}";' for a, b in edges]
            return "\n".join(lines + ["}"])
        connected = {n for edge in edges for n in edge}
        lone = [n for n in order if n not in connected]
        return "\n".join([f"{a} -> {b}" for a, b in edges] + lone)
