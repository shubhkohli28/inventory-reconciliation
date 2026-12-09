import os
from contextlib import asynccontextmanager
from hmac import compare_digest
from typing import Annotated, Literal

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, StringConstraints

from inventory import review
from inventory.assistant import explain
from inventory.store import LOCAL_DATABASE_URL, prepare_demo


def db_session():
    with psycopg.connect(os.getenv("DATABASE_URL", LOCAL_DATABASE_URL), autocommit=True) as conn:
        yield conn


@asynccontextmanager
async def lifespan(_app: FastAPI):
    with psycopg.connect(os.getenv("DATABASE_URL", LOCAL_DATABASE_URL), autocommit=True) as conn:
        prepare_demo(conn)
    yield


app = FastAPI(title="Inventory Reconciliation Engine", lifespan=lifespan)
security = HTTPBearer(auto_error=False)
Database = Annotated[psycopg.Connection, Depends(db_session)]
Credentials = Annotated[HTTPAuthorizationCredentials | None, Depends(security)]
BoundedText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=1000)]


class Proposal(BaseModel):
    justification: BoundedText


class Question(BaseModel):
    question: BoundedText


def role(credentials: Credentials) -> str:
    operator = os.getenv("INVENTORY_OPERATOR_TOKEN")
    reviewer = os.getenv("INVENTORY_REVIEWER_TOKEN")
    if not operator or not reviewer or operator == reviewer:
        raise HTTPException(503, "Configure distinct operator and reviewer tokens")
    if credentials is not None:
        supplied = credentials.credentials.encode()
        if compare_digest(supplied, operator.encode()):
            return "operator"
        if compare_digest(supplied, reviewer.encode()):
            return "reviewer"
    raise HTTPException(401, "Valid bearer token required", headers={"WWW-Authenticate": "Bearer"})


Actor = Annotated[str, Depends(role)]


def read_evidence(db, event_id):
    evidence = review.count_evidence(db, event_id)
    if evidence is None:
        raise HTTPException(404, "Count not found")
    return evidence


@app.get("/health")
def health(db: Database):
    db.execute("SELECT 1")
    return {"status": "ok"}


@app.get("/counts")
def list_counts(
    db: Database, actor: Actor,
    status: Literal["all", "pending", "discrepant"] = "all",
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    pending_minutes: Annotated[int | None, Query(ge=0, le=525_600)] = None,
):
    if pending_minutes is not None and status != "pending":
        raise HTTPException(422, "pending_minutes requires status=pending")
    return review.counts(db, status, limit, pending_minutes)


@app.get("/counts/{event_id}")
def get_evidence(event_id: str, db: Database, actor: Actor):
    return read_evidence(db, event_id)


@app.get("/movements/pending")
def list_pending_movements(db: Database, actor: Actor, limit: Annotated[int, Query(ge=1, le=100)] = 20):
    return review.pending_movements(db, limit)


@app.get("/orders/{order_id}")
def get_order(order_id: str, db: Database, actor: Actor):
    order = review.order_status(db, order_id)
    if order is None:
        raise HTTPException(404, "Order not found")
    if order["conflicting_shipments"] or order["shipped"] > order["ordered"]:
        order["status"] = "discrepant"
    elif order["shipped"] == order["ordered"]:
        order["status"] = "fulfilled"
    else:
        order["status"] = "open"
    return order


@app.post("/counts/{event_id}/explain")
def explain_count(event_id: str, body: Question, db: Database, actor: Actor):
    return explain(read_evidence(db, event_id), body.question)


@app.post("/counts/{event_id}/correction")
def propose(event_id: str, body: Proposal, db: Database, actor: Actor):
    if actor != "operator":
        raise HTTPException(403, "Operator token required")
    try:
        return review.propose_correction(db, event_id, body.justification)
    except LookupError as error:
        raise HTTPException(404, str(error)) from error
    except ValueError as error:
        raise HTTPException(409, str(error)) from error


@app.post("/counts/{event_id}/correction/approve")
def approve(event_id: str, db: Database, actor: Actor):
    if actor != "reviewer":
        raise HTTPException(403, "Reviewer token required")
    try:
        return review.approve_correction(db, event_id)
    except LookupError as error:
        raise HTTPException(404, str(error)) from error
    except ValueError as error:
        raise HTTPException(409, str(error)) from error
