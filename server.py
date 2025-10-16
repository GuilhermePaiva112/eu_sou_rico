# server.py
from typing import List, Dict, Any
from pydantic import BaseModel, EmailStr
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Depends
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import create_engine, Column, Integer, String, Float, Text
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session
import uvicorn
import json

# -------------------------------
# Database setup
# -------------------------------
DATABASE_URL = "sqlite:///./funcionarios_server.db"
engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False})
Base = declarative_base()
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)

class FuncionarioModel(Base):
    __tablename__ = "funcionarios"
    id = Column(Integer, primary_key=True, index=True)
    nome = Column(String, nullable=False)
    funcao = Column(String, nullable=False)
    cep = Column(String, nullable=True)
    rua = Column(String, nullable=True)
    bairro = Column(String, nullable=True)
    cidade = Column(String, nullable=True)
    uf = Column(String, nullable=True)
    email = Column(String, nullable=False, unique=True, index=True)
    descricao = Column(Text, nullable=True)
    telefone = Column(String, nullable=True)
    portfolio = Column(Text, nullable=True)
    latitude = Column(Float, nullable=True)
    longitude = Column(Float, nullable=True)

Base.metadata.create_all(bind=engine)

# -------------------------------
# Pydantic schemas
# -------------------------------
class FuncionarioIn(BaseModel):
    nome: str
    funcao: str
    cep: str | None = None
    rua: str | None = None
    bairro: str | None = None
    cidade: str | None = None
    uf: str | None = None
    email: EmailStr
    descricao: str | None = None
    telefone: str | None = None
    portfolio: str | None = None
    latitude: float | None = None
    longitude: float | None = None

class FuncionarioOut(FuncionarioIn):
    id: int

    class Config:
        from_attributes = True  # Pydantic V2, substitui orm_mode

# -------------------------------
# WebSocket manager
# -------------------------------
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, message: Dict[str, Any]):
        text = json.dumps(message, default=str)
        to_remove = []
        for conn in list(self.active_connections):
            try:
                await conn.send_text(text)
            except Exception:
                to_remove.append(conn)
        for c in to_remove:
            self.disconnect(c)

# -------------------------------
# FastAPI app
# -------------------------------
app = FastAPI(title="EuSouRico Server")

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

manager = ConnectionManager()

# -------------------------------
# Dependency
# -------------------------------
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# -------------------------------
# CRUD endpoints
# -------------------------------
@app.get("/funcionarios", response_model=List[FuncionarioOut])
def list_funcionarios(skip: int = 0, limit: int = 100, db: Session = Depends(get_db)):
    return db.query(FuncionarioModel).offset(skip).limit(limit).all()

@app.get("/funcionarios/{func_id}", response_model=FuncionarioOut)
def get_funcionario(func_id: int, db: Session = Depends(get_db)):
    f = db.query(FuncionarioModel).filter(FuncionarioModel.id == func_id).first()
    if not f:
        raise HTTPException(status_code=404, detail="Funcionario not found")
    return f

@app.get("/funcionarios/by_email/{email}", response_model=FuncionarioOut | None)
def get_by_email(email: str, db: Session = Depends(get_db)):
    return db.query(FuncionarioModel).filter(FuncionarioModel.email == email).first()

@app.post("/funcionarios", response_model=FuncionarioOut)
async def create_funcionario(payload: FuncionarioIn, db: Session = Depends(get_db)):
    existing = db.query(FuncionarioModel).filter(FuncionarioModel.email == payload.email).first()
    if existing:
        for k, v in payload.dict().items():
            setattr(existing, k, v)
        db.add(existing)
        db.commit()
        db.refresh(existing)
        await manager.broadcast({"action": "updated", "funcionario": FuncionarioOut.from_orm(existing).dict()})
        return existing
    obj = FuncionarioModel(**payload.dict())
    db.add(obj)
    db.commit()
    db.refresh(obj)
    await manager.broadcast({"action": "created", "funcionario": FuncionarioOut.from_orm(obj).dict()})
    return obj

@app.put("/funcionarios/{func_id}", response_model=FuncionarioOut)
async def update_funcionario(func_id: int, payload: FuncionarioIn, db: Session = Depends(get_db)):
    f = db.query(FuncionarioModel).filter(FuncionarioModel.id == func_id).first()
    if not f:
        raise HTTPException(status_code=404, detail="Funcionario not found")
    for k, v in payload.dict().items():
        setattr(f, k, v)
    db.add(f)
    db.commit()
    db.refresh(f)
    await manager.broadcast({"action": "updated", "funcionario": FuncionarioOut.from_orm(f).dict()})
    return f

@app.delete("/funcionarios/{func_id}")
async def delete_funcionario(func_id: int, db: Session = Depends(get_db)):
    f = db.query(FuncionarioModel).filter(FuncionarioModel.id == func_id).first()
    if not f:
        raise HTTPException(status_code=404, detail="Funcionario not found")
    db.delete(f)
    db.commit()
    await manager.broadcast({"action": "deleted", "id": func_id})
    return {"ok": True}

# -------------------------------
# WebSocket endpoint
# -------------------------------
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)

# -------------------------------
# Run server
# -------------------------------
if __name__ == "__main__":
    import os
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("server:app", host="0.0.0.0", port=port)

