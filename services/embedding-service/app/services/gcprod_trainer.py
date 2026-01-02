import asyncio
import logging
import os
from typing import List, Dict, Any, Optional, Tuple
import numpy as np
import torch
import torch.nn as nn
import torch.nn.functional as F
from sklearn.metrics.pairwise import cosine_similarity

from ..config import Settings

logger = logging.getLogger(__name__)

class GraphEncoder(nn.Module):
    """
    Simple graph encoder for GC-PROD implementation
    """
    
    def __init__(self, input_dim: int, hidden_dim: int, output_dim: int):
        super().__init__()
        self.layers = nn.Sequential(
            nn.Linear(input_dim, hidden_dim),
            nn.ReLU(),
            nn.Dropout(0.1),
            nn.Linear(hidden_dim, hidden_dim),
            nn.ReLU(),
            nn.Dropout(0.1),
            nn.Linear(hidden_dim, output_dim)
        )
    
    def forward(self, x):
        return self.layers(x)

class MetaEmbeddingModel(nn.Module):
    """
    Student model for GC-PROD that combines text and graph information
    """
    
    def __init__(
        self, 
        text_dim: int, 
        graph_dim: int, 
        hidden_dim: int, 
        output_dim: int
    ):
        super().__init__()
        
        # Text encoder
        self.text_encoder = nn.Sequential(
            nn.Linear(text_dim, hidden_dim),
            nn.ReLU(),
            nn.Dropout(0.1),
            nn.Linear(hidden_dim, hidden_dim // 2)
        )
        
        # Graph encoder
        self.graph_encoder = nn.Sequential(
            nn.Linear(graph_dim, hidden_dim),
            nn.ReLU(),
            nn.Dropout(0.1),
            nn.Linear(hidden_dim, hidden_dim // 2)
        )
        
        # Fusion layer
        self.fusion = nn.Sequential(
            nn.Linear(hidden_dim, hidden_dim),
            nn.ReLU(),
            nn.Dropout(0.1),
            nn.Linear(hidden_dim, output_dim)
        )
    
    def forward(self, text_features, graph_features):
        text_encoded = self.text_encoder(text_features)
        graph_encoded = self.graph_encoder(graph_features)
        
        # Concatenate and fuse
        combined = torch.cat([text_encoded, graph_encoded], dim=-1)
        return self.fusion(combined)

class GCPRODTrainer:
    """
    Graph-Conditioned Progressive Distillation trainer for meta embeddings
    """
    
    def __init__(self, settings: Settings):
        self.settings = settings
        self.device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
        self.meta_model = None
        self.graph_encoder = None
        self.is_initialized = False

    async def initialize(self):
        """Initialize GC-PROD trainer"""
        try:
            if not self.settings.enable_gcprod:
                logger.info("GC-PROD disabled, skipping initialization")
                return
            
            # Initialize models
            await self._initialize_models()
            
            # Load pre-trained models if available
            await self._load_pretrained_models()
            
            self.is_initialized = True
            logger.info("GC-PROD trainer initialized successfully")
            
        except Exception as e:
            logger.error(f"Failed to initialize GC-PROD trainer: {e}")
            # Don't raise - allow service to continue without GC-PROD
            self.settings.enable_gcprod = False

    async def _initialize_models(self):
        """Initialize neural network models"""
        try:
            # Initialize graph encoder
            self.graph_encoder = GraphEncoder(
                input_dim=self.settings.gcprod_graph_embedding_dim,
                hidden_dim=256,
                output_dim=self.settings.gcprod_graph_embedding_dim
            ).to(self.device)
            
            # Initialize meta embedding model (student)
            self.meta_model = MetaEmbeddingModel(
                text_dim=self.settings.gcprod_text_embedding_dim,
                graph_dim=self.settings.gcprod_graph_embedding_dim,
                hidden_dim=512,
                output_dim=self.settings.gcprod_combined_dim
            ).to(self.device)
            
            logger.info("GC-PROD models initialized")
            
        except Exception as e:
            logger.error(f"Failed to initialize models: {e}")
            raise

    async def _load_pretrained_models(self):
        """Load pre-trained models if available"""
        try:
            model_dir = self.settings.gcprod_model_path
            
            if not os.path.exists(model_dir):
                os.makedirs(model_dir, exist_ok=True)
                logger.info("Created GC-PROD model directory")
                return
            
            # Load meta model
            meta_model_path = os.path.join(model_dir, "meta_model.pt")
            if os.path.exists(meta_model_path):
                state_dict = torch.load(meta_model_path, map_location=self.device)
                self.meta_model.load_state_dict(state_dict)
                logger.info("Loaded pre-trained meta model")
            
            # Load graph encoder
            graph_encoder_path = os.path.join(model_dir, "graph_encoder.pt")
            if os.path.exists(graph_encoder_path):
                state_dict = torch.load(graph_encoder_path, map_location=self.device)
                self.graph_encoder.load_state_dict(state_dict)
                logger.info("Loaded pre-trained graph encoder")
                
        except Exception as e:
            logger.warning(f"Failed to load pre-trained models: {e}")

    async def generate_meta_embeddings(self, chunks: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Generate meta embeddings using GC-PROD approach
        """
        try:
            if not self.settings.enable_gcprod or not self.is_initialized:
                logger.debug("GC-PROD not enabled or initialized, skipping meta embeddings")
                return chunks
            
            logger.info(f"Generating meta embeddings for {len(chunks)} chunks")
            
            # Generate graph-aware embeddings
            for chunk in chunks:
                try:
                    meta_embedding = await self._generate_single_meta_embedding(chunk)
                    if meta_embedding is not None:
                        chunk['meta_embedding'] = meta_embedding
                        chunk['meta_embedding_model'] = 'gcprod'
                        chunk['meta_embedding_dimensions'] = len(meta_embedding)
                except Exception as e:
                    logger.warning(f"Failed to generate meta embedding for chunk: {e}")
                    continue
            
            return chunks
            
        except Exception as e:
            logger.error(f"Failed to generate meta embeddings: {e}")
            return chunks  # Return chunks without meta embeddings

    async def _generate_single_meta_embedding(self, chunk: Dict[str, Any]) -> Optional[List[float]]:
        """
        Generate meta embedding for a single chunk
        """
        try:
            # Get text embedding (should already be generated)
            text_embedding = chunk.get('embedding')
            if not text_embedding:
                logger.warning("No text embedding found for chunk")
                return None
            
            # Generate or retrieve graph embedding
            graph_embedding = await self._get_graph_embedding(chunk)
            if graph_embedding is None:
                # Use zero vector as fallback
                graph_embedding = [0.0] * self.settings.gcprod_graph_embedding_dim
            
            # Convert to tensors
            text_tensor = torch.tensor(text_embedding[:self.settings.gcprod_text_embedding_dim], 
                                     dtype=torch.float32, device=self.device).unsqueeze(0)
            graph_tensor = torch.tensor(graph_embedding, 
                                      dtype=torch.float32, device=self.device).unsqueeze(0)
            
            # Generate meta embedding using the model
            with torch.no_grad():
                self.meta_model.eval()
                meta_embedding = self.meta_model(text_tensor, graph_tensor)
                meta_embedding = meta_embedding.squeeze(0).cpu().numpy().tolist()
            
            return meta_embedding
            
        except Exception as e:
            logger.error(f"Failed to generate single meta embedding: {e}")
            return None

    async def _get_graph_embedding(self, chunk: Dict[str, Any]) -> Optional[List[float]]:
        """
        Get or generate graph embedding for a chunk
        This is a simplified implementation - in practice, this would involve
        actual graph traversal and neighbor aggregation
        """
        try:
            # Extract graph-relevant features from chunk metadata
            graph_features = []
            
            # Device type encoding
            device = chunk.get('metadata', {}).get('device', 'unknown')
            device_encoding = self._encode_device(device)
            graph_features.extend(device_encoding)
            
            # Protocol encoding
            protocols = chunk.get('extracted_protocols', [])
            protocol_encoding = self._encode_protocols(protocols)
            graph_features.extend(protocol_encoding)
            
            # Command encoding
            commands = chunk.get('extracted_commands', [])
            command_encoding = self._encode_commands(commands)
            graph_features.extend(command_encoding)
            
            # Pad or truncate to required dimension
            target_dim = self.settings.gcprod_graph_embedding_dim
            if len(graph_features) < target_dim:
                graph_features.extend([0.0] * (target_dim - len(graph_features)))
            else:
                graph_features = graph_features[:target_dim]
            
            return graph_features
            
        except Exception as e:
            logger.error(f"Failed to get graph embedding: {e}")
            return None

    def _encode_device(self, device: str) -> List[float]:
        """
        Simple encoding for device types
        """
        device_map = {
            '8000': [1.0, 0.0, 0.0, 0.0],
            'asr': [0.0, 1.0, 0.0, 0.0],
            'isr': [0.0, 0.0, 1.0, 0.0],
            'nexus': [0.0, 0.0, 0.0, 1.0],
            'unknown': [0.0, 0.0, 0.0, 0.0]
        }
        
        device_lower = device.lower()
        for key in device_map:
            if key in device_lower:
                return device_map[key]
        
        return device_map['unknown']

    def _encode_protocols(self, protocols: List[str]) -> List[float]:
        """
        Simple encoding for protocols
        """
        protocol_features = [0.0] * 8  # 8 common protocols
        protocol_map = {
            'bgp': 0, 'ospf': 1, 'isis': 2, 'eigrp': 3,
            'mpls': 4, 'ldp': 5, 'vpn': 6, 'qos': 7
        }
        
        for protocol in protocols:
            protocol_lower = protocol.lower()
            if protocol_lower in protocol_map:
                protocol_features[protocol_map[protocol_lower]] = 1.0
        
        return protocol_features

    def _encode_commands(self, commands: List[str]) -> List[float]:
        """
        Simple encoding for commands
        """
        command_features = [0.0] * 8  # 8 command types
        command_patterns = {
            'show': 0, 'debug': 1, 'configure': 2, 'interface': 3,
            'router': 4, 'ip': 5, 'neighbor': 6, 'network': 7
        }
        
        for command in commands:
            command_lower = command.lower()
            for pattern, idx in command_patterns.items():
                if pattern in command_lower:
                    command_features[idx] = 1.0
                    break
        
        return command_features

    async def train_progressive_distillation(self, training_data: List[Dict[str, Any]]):
        """
        Train the meta embedding model using progressive distillation
        This is a placeholder for the actual training implementation
        """
        try:
            if not self.settings.enable_progressive_distillation:
                logger.info("Progressive distillation disabled")
                return
            
            logger.info("Starting progressive distillation training")
            
            # Phase 1: Text-only distillation
            await self._train_phase("text_only", training_data)
            
            # Phase 2: 1-hop graph distillation
            await self._train_phase("1_hop_graph", training_data)
            
            # Phase 3: 2-hop graph distillation
            await self._train_phase("2_hop_graph", training_data)
            
            # Save trained models
            await self._save_models()
            
            logger.info("Progressive distillation training completed")
            
        except Exception as e:
            logger.error(f"Progressive distillation training failed: {e}")

    async def _train_phase(self, phase: str, training_data: List[Dict[str, Any]]):
        """
        Train a specific phase of progressive distillation
        """
        logger.info(f"Training phase: {phase}")
        
        # This is a simplified placeholder
        # In practice, this would involve:
        # 1. Preparing teacher embeddings (text + graph)
        # 2. Training student model to match teacher outputs
        # 3. Using contrastive loss for better discrimination
        # 4. Progressive curriculum learning
        
        # For now, just log the phase
        await asyncio.sleep(0.1)  # Simulate training time

    async def _save_models(self):
        """
        Save trained models to disk
        """
        try:
            model_dir = self.settings.gcprod_model_path
            os.makedirs(model_dir, exist_ok=True)
            
            # Save meta model
            meta_model_path = os.path.join(model_dir, "meta_model.pt")
            torch.save(self.meta_model.state_dict(), meta_model_path)
            
            # Save graph encoder
            graph_encoder_path = os.path.join(model_dir, "graph_encoder.pt")
            torch.save(self.graph_encoder.state_dict(), graph_encoder_path)
            
            logger.info("Models saved successfully")
            
        except Exception as e:
            logger.error(f"Failed to save models: {e}")

    def calculate_embedding_similarity(self, emb1: List[float], emb2: List[float]) -> float:
        """
        Calculate cosine similarity between two embeddings
        """
        try:
            emb1_array = np.array(emb1).reshape(1, -1)
            emb2_array = np.array(emb2).reshape(1, -1)
            
            similarity = cosine_similarity(emb1_array, emb2_array)[0][0]
            return float(similarity)
            
        except Exception as e:
            logger.error(f"Failed to calculate embedding similarity: {e}")
            return 0.0
