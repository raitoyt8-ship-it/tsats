import sys, fitz
sys.stdout.reconfigure(encoding='utf-8')

MN_SPECIAL = {0xBF: 'ү', 0xBA: 'ө', 0xAF: 'Ү', 0xAA: 'Ө', 0xB8: 'ё', 0xB4: 'ь'}
def fix_mn(text):
    result = []
    for ch in text:
        cp = ord(ch)
        if cp in MN_SPECIAL:
            result.append(MN_SPECIAL[cp])
        elif 0xC0 <= cp <= 0xFF:
            try:
                result.append(bytes([cp]).decode('cp1251'))
            except Exception:
                result.append(ch)
        else:
            result.append(ch)
    return ''.join(result)

files = [
    'Tsats_2024.27(50).pdf',
    'Tsats_2024.28(51).pdf',
    'Tsats_2024.29(52).pdf',
    'Tsats_2025.30(53).pdf',
    'Tsats_2025.31(54).pdf',
    'Tsats_2026.25(55).pdf',
]

for fname in files:
    path = f'seed_pdfs/{fname}'
    doc = fitz.open(path)
    print(f'\n=== {fname}: {len(doc)} pages ===')
    p1_raw = doc[0].get_text()
    has_issn_raw = 'ISSN' in p1_raw
    print(f'  ISSN in page1: {has_issn_raw}')

    # Check first 10 pages for TOC
    toc_found = False
    for i in range(min(10, len(doc))):
        t = fix_mn(doc[i].get_text())
        if 'ТОВЧООН' in t or 'АГУУЛГА' in t or 'CONTENT' in t:
            print(f'  TOC keyword at page {i+1}:')
            lines = t[:500].split('\n')
            for ln in lines[:20]:
                if ln.strip():
                    print(f'    {ln.strip()}')
            toc_found = True
            break
    if not toc_found:
        print('  No TOC keyword in first 10 pages')
        for i in range(min(5, len(doc))):
            t = fix_mn(doc[i].get_text())
            first_line = t.strip().split('\n')[0] if t.strip() else ''
            print(f'  Page {i+1}: {first_line[:80]}')
    doc.close()
