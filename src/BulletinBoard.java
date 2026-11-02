import java.util.Optional;

public interface BulletinBoard {

    //Voeg versleuteld bericht v met tag t toe aan vakje i
    //index i:
    //versleuteld bericht v: ciphertext: byte[]
    //tag t: hash: byte[]

    //toevoegen (value, tag) toe aan cel i
    void add(int index, byte[] value, byte[] tag);

    //Zoek tag in cel i
    //Verwijder atomair
    //Niet gevonden: retourneer niks
    Optional<byte[]> get(int index, byte[] token);
}
