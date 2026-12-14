-- {"operators": "ORDER,LIMIT", "complexity": "low", "is_incremental": true, "has_nulls": false, "has_cast": false, "has_case": false, "tables": "STOCK", "refresh_type": "SIMPLE_PROJECTION"}
SELECT * FROM STOCK ORDER BY S_QUANTITY ASC, S_W_ID, S_I_ID LIMIT 5;
