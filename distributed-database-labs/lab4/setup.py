import os

# 要创建的目录
dirs = [
    'src/framework',
    'src/scenarios', 
    'src/experiments',
    'src/utils'
]

# 创建目录
for d in dirs:
    os.makedirs(d, exist_ok=True)
    print(f"Created: {d}")

print("✅ Done! Created lab4 directory structure.")