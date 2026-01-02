import re
from typing import Dict, Any, List

class EntityExtractor:
    def __init__(self, confidence_threshold: float = 0.6):
        self.conf_threshold = confidence_threshold
        self.device_regex = [
            (re.compile(r"asr\s*(\d+[a-z\-]*)", re.I), "Model"),
            (re.compile(r"8000\s*series|8000", re.I), "Family"),
            (re.compile(r"nexus\s+(\d+[a-z\-]*)", re.I), "Model"),
        ]
        self.error_code_regex = [(re.compile(r"%[A-Z_]+-\d+-[A-Z_]+"), "ErrorCode")]
        self.protocols = ["bgp", "ospf", "isis", "mpls", "vpn", "qos"]

    def extract(self, chunk: Dict[str, Any]) -> Dict[str, List[Dict[str, Any]]]:
        text = chunk.get("text", "")
        entities: Dict[str, List[Dict[str, Any]]] = {"Model": [], "Family": [], "ErrorCode": [], "Protocol": []}

        for pattern, etype in self.device_regex:
            for m in pattern.findall(text):
                val = m if isinstance(m, str) else m[0]
                entities[etype].append({"value": val, "confidence": 0.8})
        for pattern, etype in self.error_code_regex:
            for m in pattern.findall(text):
                entities[etype].append({"value": m, "confidence": 0.9})
        lower = text.lower()
        for p in self.protocols:
            if p in lower:
                entities["Protocol"].append({"value": p.upper(), "confidence": 0.7})
        return entities

    def triples(self, chunk: Dict[str, Any], entities: Dict[str, List[Dict[str, Any]]]) -> List[Dict[str, Any]]:
        triples: List[Dict[str, Any]] = []
        # Simple heuristic relations
        for prot in entities.get("Protocol", []):
            if prot["confidence"] >= self.conf_threshold:
                triples.append({
                    "subject": {"type": "Protocol", "name": prot["value"]},
                    "predicate": "mentioned_in",
                    "object": {"type": "Chunk", "key": chunk.get("chunk_id")},
                    "confidence": prot["confidence"],
                })
        for err in entities.get("ErrorCode", []):
            triples.append({
                "subject": {"type": "ErrorCode", "name": err["value"]},
                "predicate": "described_in",
                "object": {"type": "Chunk", "key": chunk.get("chunk_id")},
                "confidence": err["confidence"],
            })
        return triples

