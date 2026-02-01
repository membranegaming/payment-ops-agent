"""Check dataset success rate."""
import json

# Read first 500 lines
with open('payment_agent/data/generated/sbi_upi_outage.jsonl', 'r') as f:
    lines = [f.readline() for _ in range(500)]

statuses = []
for line in lines:
    if line.strip():
        data = json.loads(line)
        statuses.append(data['status'])

success = statuses.count('success')
failed = statuses.count('failed')
rate = success / len(statuses) * 100

print(f"First 500 transactions:")
print(f"  Total: {len(statuses)}")
print(f"  Success: {success}")
print(f"  Failed: {failed}")
print(f"  Success Rate: {rate:.1f}%")
