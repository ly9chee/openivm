-- {"operators": "ORDER,LIMIT", "complexity": "low", "is_incremental": true, "has_nulls": false, "has_cast": false, "has_case": false, "tables": "CUSTOMER", "refresh_type": "SIMPLE_PROJECTION", "mv_verified": true}
SELECT * FROM CUSTOMER ORDER BY C_W_ID, C_D_ID, C_ID LIMIT 4;
