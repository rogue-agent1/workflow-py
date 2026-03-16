#!/usr/bin/env python3
"""Workflow engine — DAG-based task execution."""
import sys

class Task:
    def __init__(self, name, fn, deps=None):
        self.name=name;self.fn=fn;self.deps=deps or [];self.result=None;self.status="pending"

class Workflow:
    def __init__(self, name="workflow"): self.name=name; self.tasks={}
    def add(self, name, fn, deps=None):
        self.tasks[name]=Task(name,fn,deps or []); return self
    def _topo_sort(self):
        visited=set(); order=[]; temp=set()
        def visit(name):
            if name in temp: raise ValueError(f"Cycle detected at {name}")
            if name in visited: return
            temp.add(name)
            for dep in self.tasks[name].deps: visit(dep)
            temp.remove(name); visited.add(name); order.append(name)
        for name in self.tasks: visit(name)
        return order
    def execute(self):
        order=self._topo_sort(); results={}
        for name in order:
            task=self.tasks[name]; task.status="running"
            dep_results={d:results[d] for d in task.deps}
            task.result=task.fn(dep_results); task.status="done"
            results[name]=task.result
        return results

if __name__ == "__main__":
    wf=Workflow("data-pipeline")
    wf.add("extract",lambda deps:{"rows":100})
    wf.add("transform",lambda deps:{"rows":deps["extract"]["rows"],"cleaned":95},deps=["extract"])
    wf.add("validate",lambda deps:{"valid":deps["transform"]["cleaned"]>90},deps=["transform"])
    wf.add("load",lambda deps:f"Loaded {deps['transform']['cleaned']} rows" if deps["validate"]["valid"] else "SKIP",
           deps=["transform","validate"])
    results=wf.execute()
    for name,result in results.items(): print(f"  {name}: {result}")
