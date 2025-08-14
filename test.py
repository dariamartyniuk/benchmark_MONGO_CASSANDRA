import json
from data.generator import generate_record

for size in ["small", "medium", "large"]:
    for nested in [False, True]:
        doc = generate_record(size=size, nested=nested)
        json_str = json.dumps(doc, default=str)
        byte_size = len(json_str.encode('utf-8'))
        print(f"{size.capitalize()} / {'Nested' if nested else 'Flat'}: {byte_size} bytes")
