#!/usr/bin/env python3
"""
Test mixed property expressions with denormalized nodes

Issue: Expressions like s.code + t.code where s and t are both denormalized
need edge context to resolve properties correctly: s reads the edge row's
origin columns, t its destination columns.
"""

import pytest
import requests
import os
CLICKGRAPH_URL = os.getenv("CLICKGRAPH_URL", "http://localhost:7475")
import json

BASE_URL = f"{CLICKGRAPH_URL}"

SCHEMA = "denormalized_flights"  # db_denormalized.flights_denorm: Airport is embedded in the edge row


def run(query):
    response = requests.post(
        f"{BASE_URL}/query",
        json={"query": query, "schema_name": SCHEMA},
        headers={"Content-Type": "application/json"}
    )
    assert response.status_code == 200, f"Query failed: {response.text}"
    return response.json()["results"]


def test_denormalized_where_mixed_expression():
    """WHERE clause with FROM and TO properties in one expression: each side reads its own column."""
    # The flights are LAX->JFK, SFO->ORD, ATL->LAX, DEN->PHX, JFK->LAX, ORD->DEN, LAX->ATL, LAX->ORD.
    rows = run("""
    MATCH (s:Airport)-[f:FLIGHT]->(t:Airport)
    WHERE s.code + '-' + t.code = 'LAX-JFK'
    RETURN s.code, t.code
    """)
    assert rows == [{"s.code": "LAX", "t.code": "JFK"}]
    # the reverse pair is a different flight, and a pair that does not fly is none
    rows = run("""
    MATCH (s:Airport)-[f:FLIGHT]->(t:Airport)
    WHERE s.code + '-' + t.code IN ['JFK-LAX', 'JFK-ORD']
    RETURN s.code, t.code
    """)
    assert rows == [{"s.code": "JFK", "t.code": "LAX"}]


def test_denormalized_return_mixed_expression():
    """RETURN with a computed expression over the FROM and TO properties."""
    rows = run("""
    MATCH (s:Airport)-[f:FLIGHT]->(t:Airport)
    WHERE s.city = 'Los Angeles'
    RETURN s.code, t.code, s.city + ' to ' + t.city AS route
    ORDER BY t.code
    """)
    assert rows == [
        {"s.code": "LAX", "t.code": "ATL", "route": "Los Angeles to Atlanta"},
        {"s.code": "LAX", "t.code": "JFK", "route": "Los Angeles to New York"},
        {"s.code": "LAX", "t.code": "ORD", "route": "Los Angeles to Chicago"},
    ]

def test_sql_generation_only():
    """Test SQL generation without execution"""
    query = """
    MATCH (s:Airport)-[f:FLIGHT]->(t:Airport)
    WHERE s.x + t.y < 100
    RETURN s.code, t.code, s.a + t.b AS sum
    """
    
    response = requests.post(
        f"{BASE_URL}/query",
        json={"query": query, "sql_only": True},
        headers={"Content-Type": "application/json"}
    )
    
    print(f"\nSQL Generation Test:")
    print(f"Status: {response.status_code}")
    if response.status_code == 200:
        data = response.json()
        print(f"Generated SQL:\n{data.get('sql', 'N/A')}")
    else:
        print(f"Error: {response.text}")

if __name__ == "__main__":
    print("=" * 60)
    print("Testing Denormalized Mixed Expressions")
    print("=" * 60)
    
    print("\n1. WHERE clause with mixed properties:")
    print("-" * 60)
    test_denormalized_where_mixed_expression()
    
    print("\n2. RETURN with computed expression:")
    print("-" * 60)
    test_denormalized_return_mixed_expression()
    
    print("\n3. SQL generation only:")
    print("-" * 60)
    test_sql_generation_only()
