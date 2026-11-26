"""Pemroses teks dokumen (Document Processor) pada Worker.

Tanggung Jawab:
- Membaca dokumen teks (.txt) lokal secara aman.
- Normalisasi huruf menjadi lowercase.
- Tokenisasi teks dan pembersihan tanda baca/karakter non-alfanumerik.
- Menghapus stopwords bahasa Indonesia dan Inggris menggunakan daftar lokal (tanpa internet).
- Menghitung Term Frequency (TF) per dokumen.
- Mempertahankan informasi Document ID dan nama file dokumen.
"""

import os
import re
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Optional, Set


class DocumentProcessor:
    """Menangani pembersihan teks, tokenisasi, stopword removal, dan kalkulasi term frequency."""

    # Daftar stopwords lokal bahasa Indonesia dan Inggris (Offline murni)
    INDONESIAN_STOPWORDS: Set[str] = {
        "ada", "adalah", "adanya", "adapun", "agak", "agar", "akan", "akankah", "akhir",
        "akhiri", "akhirnya", "aku", "akulah", "amat", "amatlah", "anda", "andalah",
        "antar", "antara", "antaranya", "apa", "apaan", "apabila", "apakah", "apalagi",
        "apatah", "artinya", "asal", "asalkan", "atas", "atau", "ataukah", "ataupun",
        "awal", "awalnya", "bagai", "bagaikan", "bagaimana", "bagaimanakah", "bagaimanapun",
        "bagi", "bahkan", "bahwa", "bahwasanya", "baik", "bakal", "bakalan", "balik",
        "banyak", "bapak", "baru", "bawah", "beberapa", "begini", "beginian", "beginikah",
        "beginilah", "begitu", "begitukah", "begitulah", "begitupun", "bekerja", "belakang",
        "belakangan", "belum", "belumlah", "benar", "benarkah", "benarlah", "berada",
        "berakhir", "berakhirlah", "berakhirnya", "berapa", "berapakah", "berapalah",
        "berapapun", "berarti", "berawal", "berbagai", "berdatangan", "dapat", "dari",
        "daripada", "dekat", "demi", "demikian", "demikianlah", "dengan", "depan", "di",
        "dia", "diakhiri", "diakhirinya", "dialah", "diantara", "diantaranya", "diberi",
        "diberikan", "diberikannya", "dibuat", "dibuatnya", "didapat", "didatangkan",
        "digunakan", "diibaratkan", "diibaratkannya", "diingat", "diingatkan", "diinginkan",
        "dijawab", "dijelaskan", "dijelaskannya", "dikarenakan", "dikatakan", "dikatakannya",
        "dikerjakan", "diketahui", "diketahuinya", "dikira", "dilakukan", "dilalui",
        "dilihat", "dimaksud", "dimaksudkan", "dimaksudkannya", "dimaksudnya", "diminta",
        "dimintai", "dimisalkan", "dimulai", "dimulailah", "dimulainya", "dimungkinkan",
        "dini", "dipastikan", "diperbuat", "diperbuatnya", "dipergunakan", "diperkirakan",
        "diperlihatkan", "diperlukan", "diperlukannya", "dipersoalkan", "dipunyai", "diri",
        "dirinya", "disampaikan", "disebut", "disebutkan", "disebutkannya", "disini",
        "disinilah", "ditambahkan", "ditandaskan", "ditanya", "ditanyai", "ditanyakan",
        "ditegaskan", "ditemukan", "ditentukan", "ditentukannya", "dituturkan", "dituturkannya",
        "diucapkan", "diucapkannya", "diungkapkan", "dong", "dua", "dulu", "empat",
        "enggak", "enggaknya", "entah", "entahlah", "guna", "gunakan", "hal", "hampir",
        "hanya", "hanyalah", "hari", "harus", "haruslah", "harusnya", "hendak", "hendaklah",
        "hendaknya", "hingga", "ia", "ialah", "ibarat", "ibaratkan", "ibaratnya", "ibu",
        "ikut", "ingat", "ingin", "inginkah", "inginkan", "ini", "inikah", "inilah",
        "itu", "itukah", "itulah", "jadi", "jadilah", "jadinya", "jangan", "jangankan",
        "janganlah", "jauh", "jawab", "jawaban", "jawabnya", "jelas", "jelaskan", "jelaslah",
        "jelasnya", "jika", "jikalau", "juga", "jumlah", "jumlahnya", "justru", "kala",
        "kalau", "kalaulah", "kalaupun", "kalian", "kami", "kamilah", "kamu", "kamulah",
        "kan", "kapan", "kapankah", "kapanpun", "karena", "karenanya", "kasus", "kata",
        "katakan", "katakanlah", "katanya", "ke", "keadaan", "kebetulan", "kecil", "kedua",
        "keduanya", "keinginan", "kelamaan", "kelihatan", "kelihatannya", "kelima", "keluar",
        "kembali", "kemudian", "kemungkinan", "kemungkinannya", "kenapa", "kepada", "kepadanya",
        "kesampaian", "keseluruhan", "keseluruhannya", "keterlaluan", "ketika", "khususnya",
        "kini", "kinilah", "kira", "kiranya", "kita", "kitalah", "kok", "kurang",
        "lagi", "lagian", "lah", "lain", "lainnya", "lalu", "lama", "lamanya", "lanjut",
        "lanjutnya", "lebih", "lewat", "lima", "luar", "macam", "maka", "makanya",
        "makin", "malah", "malahan", "mampu", "mampukah", "mana", "manakala", "manalagi",
        "maupun", "melainkan", "melakukan", "melalui", "melihat", "melihatnya", "memang",
        "memastikan", "memberi", "memberikan", "membuat", "memerlukan", "memihak", "meminta",
        "memintakan", "memisalkan", "memperbuat", "mempergunakan", "memperkirakan", "memperlihatkan",
        "mempersiapkan", "mempersoalkan", "mempertanyakan", "mempunyai", "memulai", "memungkinkan",
        "menaiki", "menandaskan", "menanti", "menantikan", "menanya", "menanyai", "menanyakan",
        "mendapat", "mendapatkan", "mendatang", "mendatangi", "mendatangkan", "menegaskan",
        "mengakhiri", "mengapa", "mengatakan", "mengatakannya", "mengenai", "mengerjakan",
        "mengetahui", "menggunakan", "menghendaki", "mengibaratkan", "mengibaratkannya",
        "mengingat", "mengingatkan", "menginginkan", "mengira", "mengucapkan", "mengucapkannya",
        "mengungkapkan", "menjadi", "menjawab", "menuju", "menunjuk", "menunjuki", "menunjukkan",
        "menunjuknya", "menurut", "menurutnya", "menyampaikan", "menyangkut", "menyatakan",
        "menyebutkan", "menyeluruh", "menyiapkan", "merasa", "mereka", "merekalah", "merupakan",
        "meski", "meskipun", "meyakini", "meyakinkan", "minta", "mirip", "misal", "misalkan",
        "misalnya", "mula", "mulai", "mulailah", "mulanya", "mungkin", "mungkinkah", "nah",
        "naik", "namun", "nanti", "nantinya", "nyaris", "nyatanya", "oleh", "olehnya",
        "pada", "padahal", "padanya", "pak", "paling", "panjang", "pantas", "para",
        "pasti", "pastilah", "penting", "pentingnya", "per", "percuma", "perlu", "perlukah",
        "perlunya", "pernah", "persoalan", "pertama", "pertama-tama", "pertanyaan", "pertanyakan",
        "pihak", "pihaknya", "pukul", "pula", "pun", "punya", "rasa", "rasanya", "rata",
        "rupanya", "saat", "saatnya", "saja", "sajalah", "saling", "sama", "sama-sama",
        "sambil", "sampai", "sampai-sampai", "sampaikan", "sana", "sangat", "sangatlah",
        "satu", "saya", "sayalah", "se", "sebab", "sebabnya", "sebagai", "sebagaimana",
        "sebagainya", "sebagian", "sebaik", "sebaik-baiknya", "sebaiknya", "sebaliknya",
        "sebanyak", "sebegitu", "sebelum", "sebelumnya", "sebenarnya", "seberapa", "sebesar",
        "sebetulnya", "sebisanya", "sebuah", "sebut", "sebutlah", "sebutnya", "secara",
        "secukupnya", "sedang", "sedangkan", "sedemikian", "sedikit", "sedikitnya", "seenaknya",
        "segala", "segalanya", "segera", "seharusnya", "sehingga", "seingat", "sejak",
        "sejauh", "sejenak", "sejumlah", "sekadar", "sekadarnya", "sekali", "sekalian",
        "sekaligus", "sekalipun", "sekarang", "sekaranglah", "sekecil", "seketika", "sekiranya",
        "sekitar", "sekitarnya", "sekurang-kurangnya", "sekurangnya", "sela", "selain",
        "selaku", "selalu", "selama", "selama-lamanya", "selamanya", "selanjutnya", "seluruh",
        "seluruhnya", "semacam", "semakin", "semampu", "semampunya", "semasa", "semasih",
        "semata", "semata-mata", "semaunya", "sementara", "semisal", "semisalnya", "sempat",
        "semua", "semuanya", "semula", "sendiri", "sendirian", "sendirinya", "seolah",
        "seolah-olah", "seorang", "sepanjang", "sepantasnya", "sepantasnyalah", "seperlunya",
        "seperti", "sepertinya", "sepihak", "sering", "seringnya", "serta", "serupa",
        "sesaat", "sesama", "sesampai", "sesegera", "sesekali", "seseorang", "sesuatu",
        "sesuatunya", "sesudah", "sesudahnya", "setelah", "setempat", "setengah", "seterusnya",
        "setiap", "setiba", "setibanya", "setidak-tidaknya", "setidaknya", "setinggi",
        "seusai", "sewaktu", "siap", "siapa", "siapakah", "siapapun", "sini", "sinilah",
        "suatu", "sudah", "sudahlah", "sudahnya", "sungguh", "sungguhpun", "sumber",
        "tahu", "tahun", "tak", "tambah", "tambahnya", "tampak", "tampaknya", "tandas",
        "tandasnya", "tanpa", "tanya", "tanyakan", "tanyanya", "tapi", "tegas", "tegasnya",
        "telah", "tempat", "tengah", "tentang", "tentu", "tentulah", "tentunya", "tepat",
        "terakhir", "terasa", "terbanyak", "terdahulu", "terdapat", "terdiri", "terhadap",
        "terhadapnya", "teringat", "teringat-ingat", "terjadi", "terjadilah", "terjadinya",
        "terkira", "terlalu", "terlebih", "terlihat", "termasuk", "ternyata", "tersampaikan",
        "tersebut", "tersebutlah", "tertentu", "tertuju", "terus", "terutama", "tetap",
        "tetapi", "tiap", "tiba", "tiba-tiba", "tidak", "tidakkah", "tidaklah", "tiga",
        "tinggi", "toh", "tunjuk", "turut", "tutur", "tuturnya", "ucap", "ucapnya",
        "ujar", "ujarnya", "umum", "umumnya", "ungkap", "ungkapnya", "untuk", "usah",
        "usai", "waduh", "wah", "wahai", "waktu", "waktunya", "walau", "walaupun", "wong",
        "yaitu", "yakin", "yakni", "yang",
    }

    ENGLISH_STOPWORDS: Set[str] = {
        "a", "about", "above", "after", "again", "against", "all", "am", "an", "and",
        "any", "are", "aren't", "as", "at", "be", "because", "been", "before", "being",
        "below", "between", "both", "but", "by", "can't", "cannot", "could", "couldn't",
        "did", "didn't", "do", "does", "doesn't", "doing", "don't", "down", "during",
        "each", "few", "for", "from", "further", "had", "hadn't", "has", "hasn't",
        "have", "haven't", "having", "he", "he'd", "he'll", "he's", "her", "here",
        "here's", "hers", "herself", "him", "himself", "his", "how", "how's", "i",
        "i'd", "i'll", "i'm", "i've", "if", "in", "into", "is", "isn't", "it", "it's",
        "its", "itself", "let's", "me", "more", "most", "mustn't", "my", "myself",
        "no", "nor", "not", "of", "off", "on", "once", "only", "or", "other", "ought",
        "our", "ours", "ourselves", "out", "over", "own", "same", "shan't", "she",
        "she'd", "she'll", "she's", "should", "shouldn't", "so", "some", "such", "than",
        "that", "that's", "the", "their", "theirs", "them", "themselves", "then", "there",
        "there's", "these", "they", "they'd", "they'll", "they're", "they've", "this",
        "those", "through", "to", "too", "under", "until", "up", "very", "was", "wasn't",
        "we", "we'd", "we'll", "we're", "we've", "were", "weren't", "what", "what's",
        "when", "when's", "where", "where's", "which", "while", "who", "who's", "whom",
        "why", "why's", "with", "won't", "would", "wouldn't", "you", "you'd", "you'll",
        "you're", "you've", "your", "yours", "yourself", "yourselves"
    }

    def __init__(self, custom_stopwords: Optional[Set[str]] = None):
        self.stopwords: Set[str] = set(self.INDONESIAN_STOPWORDS) | set(self.ENGLISH_STOPWORDS)
        if custom_stopwords:
            self.stopwords.update(custom_stopwords)

    def clean_and_tokenize(self, text: str) -> List[str]:
        """Membersihkan teks dan menghasilkan token kata bersih.

        Tahapan:
        1. Normalisasi lowercase (Case Folding).
        2. Ekstraksi kata alfanumerik (mengabaikan tanda baca).
        3. Penyaringan stopwords (Indonesian & English).
        4. Memfilter token kosong atau bernilai angka murni tunggal.
        """
        if not text or not isinstance(text, str):
            return []

        # 1. Lowercase
        normalized_text = text.lower()

        # 2. Ekstraksi token alfanumerik dengan regex
        raw_tokens = re.findall(r"\b[a-z0-9]+(?:[-_][a-z0-9]+)*\b", normalized_text)

        # 3. Filter stopwords dan token dengan panjang minimal 2 karakter
        clean_tokens: List[str] = []
        for token in raw_tokens:
            token = token.strip("-_")
            if len(token) >= 2 and token not in self.stopwords:
                clean_tokens.append(token)

        return clean_tokens

    def calculate_term_frequencies(self, tokens: List[str]) -> Dict[str, int]:
        """Menghitung frekuensi kemunculan (Term Frequency) setiap kata dalam dokumen."""
        if not tokens:
            return {}
        return dict(Counter(tokens))

    def read_document_file(self, filepath: str) -> str:
        """Membaca isi file teks (.txt) dengan penanganan encoding UTF-8 dan fallback Latin-1."""
        path = Path(filepath)
        if not path.exists() or not path.is_file():
            raise FileNotFoundError(f"File dokumen tidak ditemukan: {filepath}")

        try:
            with open(path, "r", encoding="utf-8") as f:
                return f.read()
        except UnicodeDecodeError:
            with open(path, "r", encoding="latin-1") as f:
                return f.read()

    def process_document(
        self,
        doc_id: str,
        content: str,
        filename: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Memproses 1 unit dokumen teks dan mengembalikan metadata serta term frequencies.

        Format Return:
        {
            "doc_id": "DOC001",
            "filename": "artikel1.txt",
            "tokens_count": 142,
            "unique_terms_count": 68,
            "term_frequencies": {"sistem": 3, "terdistribusi": 2, ...}
        }
        """
        tokens = self.clean_and_tokenize(content)
        term_freqs = self.calculate_term_frequencies(tokens)

        return {
            "doc_id": doc_id,
            "filename": filename or f"{doc_id}.txt",
            "tokens_count": len(tokens),
            "unique_terms_count": len(term_freqs),
            "term_frequencies": term_freqs,
        }
