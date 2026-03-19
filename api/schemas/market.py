from pydantic import BaseModel, Field
from typing import List, Dict, Optional
from datetime import datetime

# v3.5 Schemas optimizados para Frontend

class MarketSummary(BaseModel):
    pair: str
    mpi: int = Field(..., ge=0, le=100)
    state: str
    spread: float
    flow_velocity_buy: float
    flow_velocity_sell: float
    timestamp: datetime

class VolumeBlock(BaseModel):
    pos_range: str # e.g. "1-10"
    buy_flow: float
    sell_flow: float

class VolumeProfile(BaseModel):
    pair: str
    blocks: List[VolumeBlock]
    rotation_ratio_buy: float
    rotation_ratio_sell: float
    timestamp: datetime

class MerchantIntel(BaseModel):
    nickname: str
    id: str
    score: float
    classification: str
    fingerprint: str
    last_seen: datetime

class TopBotsResponse(BaseModel):
    last_update: datetime
    participants: List[MerchantIntel]
