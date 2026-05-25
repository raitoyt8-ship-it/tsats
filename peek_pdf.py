import fitz, sys
sys.stdout.reconfigure(encoding='utf-8')

MN_CHAR_MAP = str.maketrans({
    ord('¿'): 'ү', ord('º'): 'ő', ord('¯'): 'Ү',
    ord('ª'): 'Ő', ord('¸'): 'ё',
})
def fix_mn(text):
    result = []
    for ch in text:
        cp = ord(ch)
        if 0xC0 <= cp <= 0xFF:
            try: result.append(bytes([cp]).decode('cp1251'))
            except: result.append(ch)
        elif cp in {0xBF,0xBA,0xAF,0xAA,0xB8}:
            result.append(ch.translate(MN_CHAR_MAP))
        else:
            result.append(ch)
    return ''.join(result)

pdf = sys.argv[1]
doc = fitz.open(pdf)
print(f"Total pages: {len(doc)}")
for i in range(min(8, len(doc))):
    raw = doc[i].get_text()
    fixed = fix_mn(raw)
    print(f"\n=== PAGE {i+1} ===")
    print(fixed[:600])
doc.close()
