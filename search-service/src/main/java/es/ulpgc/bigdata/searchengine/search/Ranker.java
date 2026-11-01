package es.ulpgc.bigdata.searchengine.search;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.function.IntPredicate;

/**
 * Interseccion AND y puntuacion TF-IDF: score(b) = suma de tf(t,b) * ln(1 + N / df(t)).
 * No depende de la base de datos para poder probarla y medirla aparte (JMH).
 */
public final class Ranker {

    /** Postings de un termino con los ids ordenados de menor a mayor. */
    public record TermPostings(String term, int[] bookIds, int[] tfs) {
        public int df() {
            return bookIds.length;
        }
    }

    public record Hit(int bookId, double score) {}

    /** Orden total: score descendente y, si empatan, book_id ascendente. Asi las paginas son estables. */
    public static final Comparator<Hit> ORDER = Comparator.comparingDouble(Hit::score).reversed()
            .thenComparingInt(Hit::bookId);

    private Ranker() {}

    public static List<Hit> rank(List<TermPostings> terms, int totalBooks, IntPredicate filter) {
        if (terms.isEmpty()) return List.of();
        // se recorre el termino mas raro y se busca en los demas
        TermPostings[] sorted = terms.toArray(new TermPostings[0]);
        Arrays.sort(sorted, Comparator.comparingInt(TermPostings::df));
        if (sorted[0].df() == 0) return List.of();

        double[] idf = new double[sorted.length];
        for (int i = 0; i < sorted.length; i++) idf[i] = Math.log(1.0 + (double) totalBooks / sorted[i].df());

        List<Hit> hits = new ArrayList<>();
        TermPostings rarest = sorted[0];
        candidates:
        for (int k = 0; k < rarest.bookIds().length; k++) {
            int bookId = rarest.bookIds()[k];
            double score = rarest.tfs()[k] * idf[0];
            for (int i = 1; i < sorted.length; i++) {
                int pos = Arrays.binarySearch(sorted[i].bookIds(), bookId);
                if (pos < 0) continue candidates;
                score += sorted[i].tfs()[pos] * idf[i];
            }
            if (filter.test(bookId)) hits.add(new Hit(bookId, score));
        }
        hits.sort(ORDER);
        return hits;
    }
}
