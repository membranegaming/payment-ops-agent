"""Check dataset success rate throughout the file."""
import json

def check_ranges(filename):
    print(f"\n=== Checking {filename} ===")
    
    with open(f'payment_agent/data/generated/{filename}', 'r') as f:
        # Check different parts of the file
        ranges = [(0, 500), (10000, 10500), (50000, 50500), (100000, 100500)]
        
        for start, end in ranges:
            f.seek(0)
            for _ in range(start):
                f.readline()
            
            statuses = []
            for _ in range(end - start):
                line = f.readline()
                if not line.strip():
                    break
                data = json.loads(line)
                statuses.append(data['status'])
            
            if statuses:
                success = statuses.count('success')
                rate = success / len(statuses) * 100
                print(f"  Lines {start}-{end}: {rate:.1f}% success ({len(statuses)} txns)")

# Check each dataset
for dataset in ['sbi_upi_outage.jsonl', 'gateway_throttling.jsonl', 'normal_traffic.jsonl']:
    try:
        check_ranges(dataset)
    except Exception as e:
        print(f"Error with {dataset}: {e}")
