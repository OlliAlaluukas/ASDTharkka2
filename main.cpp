/* Kääntäminen: g++ -w main.cpp -o main -pthread -lrt */

/* Tukee sekä prosessi- että thread-pohjaista rinnakkaistamista */
/* Käyttö: ./main prosessit N tai ./main threadit N (missä N = rottien määrä) */

/* TEHTÄVÄT TOTEUTETTU:
 * 1) Prosessitoteutus (2p) 
 * 2) Säietoteutus (2p) 
 * 3) Prosessien jaettu muisti + semafori (2p)  
 * 4) Säikeiden jaettu muisti + eksklusiivisuus (2p)
 * 5) Suspend prosesseille (2p)
 * 6) Suspend säikeille (2p)
 * 7) Bounded buffer prosesseille (1p)
 * 8) Bounded buffer säikeille (1p)
 * 9) IPC umpikujien jako (2p)
 * 10) Väistäminen & deadlock-esto (2p)
 *
 * YHTEENSÄ: 18 / 18 pistettä
 */

//peruskirjastot mitä tarvii aika lailla aina kehitystyössä
//OPISKELIJA: lisää tarvitsemasi peruskirjastot
#include <iostream>
#include <vector>
#include <string>
//lisäämäni kirjastot
#include <cstdlib>      // exit(), atoi()
#include <cstring>      // strcmp()
#include <sys/types.h>  // pid_t, key_t

//rinnakaisuuden peruskirjastot
//OPISKLEIJA: lisää tarvittaessa lisää kirjastoja, muista käyttää -pthread lippua käännöksessä ja tarvittaessa -lrt lippua myös
//Huom! Rinnakkaisuusasioista on eri versioita (c++, POSIX/pthread, SystemV)
//Kaikkien käyttö on sallittua
#include <sys/shm.h>    // jaetun muistin kirjasto: shmget(), shmat()
#include <fcntl.h>      //S_IRUSR | S_IWUSR määrittelyt esim jaettua muistia varten
#include <unistd.h>     //esim fork() määrittely ja muut prosessimäärittelyt
#include <sys/wait.h>   
#include <semaphore.h>
#include <pthread.h>    // pthread perussäiemäärittelyt
//lisätyt kirjastot
#include <signal.h>     // signaalit suspend-toiminnallisuuteen
#include <fstream>      // tiedostonkirjoitus valokuville
#include <sys/msg.h>    // viestijono IPC:hen

using namespace std;

//kaikkialla tarvittavat tunnisteet  määritellään globaalilla alueella
//OPISKELIJA: muistele harjoituksista miten eri asiat määriteltiin
//OPISKELIJA: tehtäväsi on sijoittaa itse labyrinttikin jaettuun muistialueeseen ja käyttää sitä sieltä
//->eli:labyrintin käyttö globaalilta alueelta jaetun muistin käyttöön
//vinkki: kannattaa määritellä pointteri nimeltä labyrintti kaksiuloitteiseen taulukkoon jolloin nykytoteutus toimii sellaisenaan
//parent/main alustaa jaettun muistin (eli kirjoittaa sinne) nuo labyrintin alkiot
//poista labyrintti kokonaan globaalilta alueelta, ohjelman pitäisi toimia 
//mieti harjoituksista opitun perusteella paljonko labyrintti vähintään tarvitsee jaettua muistia
//tee kaikki ratkaisut niin että ohjelma toimii millä tahansa labyrintilla

//definet voi jättää globaalille alueelle, ne on sitten tiedossa koko tiedostossa
#define KORKEUS 100
#define LEVEYS 100
#define MAX_ROTAT 10  // Maksimi rottien määrä
#define BUFFER_SIZE 5  // Bounded buffer koko (tehtävä 7 & 8)
#define SNAPSHOT_INTERVAL 500000  // Valokuvien väli nanosekunteina (tehtävä 5 & 6)


int labyrinttiAlku[KORKEUS][LEVEYS] = {
    {1,3,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1},
    {1,0,0,0,0,0,0,0,1,0,0,0,0,0,0,0,0,0,0,2,0,2,0,0,0,0,1,0,0,0,1,0,0,0,1,0,0,2,0,0,0,0,0,0,1,0,0,0,1,0,0,0,0,0,0,2,0,0,1,0,0,0,1,0,0,2,0,0,0,0,1,0,0,0,0,0,0,0,0,0,0,0,1,0,0,0,0,0,0,0,1,0,0,0,1,0,0,0,1,1},
    {1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,0,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,1},
    {1,0,0,0,0,0,0,0,1,0,0,0,0,0,0,0,1,0,0,0,1,0,0,0,0,0,1,0,1,0,1,2,0,0,0,0,1,0,0,0,0,0,1,0,0,0,1,0,1,2,0,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,1,0,0,2,0,0,0,0,0,0,1,0,0,0,0,2,1,0,0,0,1,0,1,0,1,0,1,0,1,0,0,0,1,1},
    {1,0,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,0,1,0,1,0,1,0,1,0,1,1,1,1},
    {1,0,0,0,0,0,1,0,1,0,1,0,0,0,1,0,1,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,0,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,0,0,1,0,0,2,0,0,1,0,0,0,1,2,0,0,1,0,0,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,1,0,1,0,0,0,1,0,0,2,0,0,1,1},
    {1,1,1,1,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,0,1,1,1,1},
    {1,0,0,0,1,0,1,2,0,0,1,0,1,0,1,0,0,0,1,0,0,0,1,0,1,0,0,0,0,0,1,0,0,2,0,0,1,0,0,2,0,0,1,0,0,2,0,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,0,0,1,0,1,0,1,0,1,0,0,0,1,0,0,2,0,2,0,0,0,0,1,0,1,0,0,2,0,0,0,0,1,0,0,0,1,1},
    {1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,1},
    {1,0,1,0,0,0,1,0,1,0,0,2,0,0,0,0,1,0,0,0,0,0,0,2,0,2,0,0,1,0,1,0,1,0,0,0,1,0,1,0,0,0,1,0,0,2,1,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,1,0,0,2,0,0,1,0,1,0,0,0,0,0,1,0,1,0,1,0,0,0,0,0,1,0,0,2,0,0,1,0,1,0,0,0,1,1},
    {1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,1},
    {1,0,0,0,0,0,1,0,1,0,1,0,0,0,1,0,0,0,0,2,0,0,0,0,0,0,0,2,1,0,0,0,0,0,1,0,0,0,1,0,1,0,1,0,0,0,1,0,1,0,1,0,1,0,1,0,0,0,1,0,1,0,0,0,0,0,1,0,0,2,0,0,1,0,0,0,1,0,0,2,1,0,0,0,1,0,0,2,0,0,1,0,0,0,1,0,0,0,1,1},
    {1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,1},
    {1,0,1,0,0,0,1,0,0,0,0,0,1,0,0,0,0,0,1,0,0,0,1,0,0,2,0,0,1,0,0,0,0,0,0,0,0,0,0,0,1,0,1,0,0,0,1,0,1,0,1,0,0,0,1,0,0,2,1,0,1,0,1,0,0,0,0,0,0,0,0,0,0,2,1,0,0,0,1,0,0,2,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,1,1},
    {1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,1},
    {1,0,1,0,0,0,0,0,0,0,1,0,0,0,1,0,0,0,1,0,0,2,0,0,1,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,1,0,0,2,1,0,0,0,1,0,0,0,1,0,0,2,1,0,0,2,0,2,0,0,1,0,0,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,0,0,0,0,1,0,1,0,1,1},
    {1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,1},
    {1,0,1,0,0,2,0,0,1,0,1,0,1,0,1,0,0,0,1,0,0,0,1,0,1,0,1,0,1,0,0,2,0,0,1,2,0,0,1,0,1,0,0,0,1,0,1,0,0,0,0,0,1,0,1,0,1,0,0,2,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,1,0,0,0,1,0,0,0,0,0,1,0,1,0,1,0,1,1},
    {1,0,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,0,1,1},
    {1,2,0,0,1,0,0,0,0,0,1,2,0,0,0,0,1,0,1,0,0,0,1,0,1,0,1,0,0,2,0,0,1,0,0,0,1,0,0,2,1,0,0,0,1,0,1,0,1,0,0,0,0,0,1,2,0,0,1,0,1,0,0,0,1,0,1,0,0,0,1,0,1,0,1,2,0,0,1,0,0,0,1,0,0,0,1,0,1,0,1,0,0,0,1,0,1,0,1,1},
    {1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,0,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,1},
    {1,0,0,0,1,0,1,0,0,0,0,0,1,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,1,0,1,0,0,0,1,0,1,0,1,0,0,0,0,0,1,0,0,0,1,0,0,0,0,0,1,0,0,0,1,2,0,0,1,0,1,0,0,0,0,0,0,0,1,0,0,2,1,2,0,0,0,0,1,0,1,0,1,1},
    {1,1,1,0,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,1},
    {1,0,1,0,1,0,1,0,0,0,0,0,0,2,1,0,1,0,0,2,1,0,0,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,1,0,0,0,1,0,0,0,0,0,1,0,1,0,1,0,0,0,0,0,1,0,0,0,1,0,0,0,1,0,0,2,1,0,0,0,0,0,0,0,0,0,1,0,1,0,0,0,0,0,1,0,1,0,1,0,0,2,0,0,1,1},
    {1,0,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,1},
    {1,2,0,0,1,0,0,0,0,2,0,0,0,0,1,0,0,2,1,0,1,0,0,0,1,0,0,0,1,0,1,0,0,2,0,0,1,0,0,2,0,0,1,0,0,0,1,0,0,2,1,0,1,0,0,0,1,0,0,0,1,0,0,0,1,2,0,0,0,0,1,0,0,0,0,0,0,0,1,0,0,2,0,0,1,0,0,0,0,2,1,2,0,0,0,0,0,0,1,1},
    {1,0,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,1},
    {1,0,1,0,0,2,0,0,1,0,0,0,1,0,0,0,1,0,1,0,1,0,0,2,1,0,0,0,1,0,0,0,1,0,0,2,0,0,0,0,0,0,1,0,0,0,1,0,1,0,1,0,0,0,1,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,0,0,0,0,0,0,1,0,1,0,0,0,0,0,0,0,0,0,1,0,1,0,1,0,0,0,1,0,1,1},
    {1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,1},
    {1,0,1,0,0,0,1,0,1,0,0,2,0,0,1,0,0,0,1,2,0,0,1,0,1,0,0,0,0,0,1,0,1,0,1,0,0,2,0,0,1,0,1,0,1,0,0,0,0,2,0,0,1,0,1,0,1,0,0,0,0,0,0,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,0,2,0,0,1,0,0,0,0,2,1,0,1,0,0,0,1,2,0,0,1,1},
    {1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,1},
    {1,0,0,0,1,0,1,0,1,0,0,2,0,0,1,0,0,0,1,0,1,0,0,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,1,0,0,0,1,0,1,0,1,0,0,0,0,0,0,0,1,0,1,0,0,0,0,2,0,0,1,0,0,2,1,0,1,0,1,0,1,0,0,0,0,0,1,0,1,0,1,0,0,2,1,0,1,0,0,2,1,0,0,0,1,1},
    {1,1,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,1},
    {1,0,0,0,1,2,0,0,1,0,1,0,0,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,1,0,0,0,0,0,1,0,1,0,1,0,0,0,1,0,1,0,0,2,0,0,0,0,0,0,1,0,0,2,0,0,1,0,0,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,1,1},
    {1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,1},
    {1,0,1,0,0,0,1,0,1,0,0,0,0,0,0,0,1,0,0,0,1,0,1,0,1,0,0,0,1,0,1,0,0,2,0,0,0,2,0,0,1,0,0,0,1,0,0,0,0,2,0,0,0,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,0,2,0,0,0,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,1,1},
    {1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,0,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,1},
    {1,0,1,0,0,0,1,0,0,0,0,2,0,0,1,0,0,0,1,0,0,2,1,0,1,0,0,0,0,2,0,0,0,0,1,0,0,0,1,0,0,0,1,0,0,2,0,0,0,0,1,0,0,0,1,0,0,0,0,0,0,0,1,0,1,0,0,0,1,0,1,0,1,0,1,0,1,0,0,0,0,0,1,0,1,2,0,0,1,0,0,2,0,0,1,0,0,0,1,1},
    {1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,1},
    {1,2,0,0,1,0,0,0,0,0,1,0,0,0,0,2,0,0,1,0,0,0,1,2,0,0,0,0,1,0,0,0,0,0,0,0,0,2,0,0,1,0,1,0,1,2,0,0,0,0,1,0,1,0,1,0,0,0,0,0,0,0,1,0,1,0,0,0,1,0,1,0,1,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,0,0,1,2,0,0,1,0,0,0,1,1},
    {1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,0,1,0,1,1,1,1,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,1},
    {1,0,1,0,1,0,0,0,1,0,0,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,0,2,0,0,0,0,0,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,1,0,1,2,0,0,1,0,0,2,0,0,1,0,0,2,0,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,1,0,0,0,1,0,1,1},
    {1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,0,1,1,1,1,1,0,1,0,1,1},
    {1,0,1,0,0,2,1,2,0,0,1,0,1,0,0,0,1,0,0,2,0,0,1,0,0,0,1,0,1,0,0,2,0,0,0,0,1,0,1,2,0,0,1,0,0,0,0,0,0,0,1,0,0,0,1,0,0,0,1,0,0,2,1,0,1,0,0,0,0,0,1,0,0,0,0,0,0,0,0,0,0,0,1,0,0,2,0,0,1,0,0,0,0,0,1,0,1,0,1,1},
    {1,0,1,0,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,1},
    {1,0,0,0,1,0,1,0,1,0,0,2,1,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,2,0,0,1,0,1,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,0,2,0,0,1,0,0,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,1,0,0,2,1,1},
    {1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,0,1,1,1,1,1,0,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,0,1,0,1,0,1,1,1,0,1,1},
    {1,0,0,0,0,2,1,0,0,0,1,0,0,0,1,0,0,2,0,0,1,0,0,0,1,0,1,0,0,0,1,0,0,2,1,0,1,0,0,0,1,0,0,0,1,0,1,2,0,0,1,0,0,0,1,0,0,0,1,2,0,0,1,0,0,0,1,0,1,0,1,0,0,2,0,0,0,2,1,0,1,2,0,0,1,0,1,0,0,0,1,0,1,0,0,0,1,0,1,1},
    {1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,0,1,0,1,1},
    {1,0,0,0,1,0,1,0,1,0,0,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,0,0,0,0,0,0,1,2,0,0,1,0,1,0,1,0,1,0,0,0,1,0,0,0,0,2,1,0,0,0,0,0,1,0,1,2,0,0,0,0,1,0,1,0,1,0,0,0,0,0,1,0,0,0,1,0,0,0,0,2,0,0,1,0,0,0,1,0,0,0,1,0,1,1},
    {1,0,1,0,1,0,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,1},
    {1,0,1,0,0,2,1,0,0,0,0,0,1,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,0,0,1,0,1,0,1,0,0,0,1,0,0,2,1,0,0,0,1,0,0,0,1,0,1,0,1,0,0,0,0,0,1,0,0,0,1,0,0,2,1,0,1,0,0,0,1,0,0,0,0,0,0,0,0,0,0,0,1,2,0,0,1,0,0,0,1,0,0,0,1,1},
    {1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,1},
    {1,0,0,0,1,0,0,0,0,0,0,0,1,0,1,2,0,2,0,0,0,0,0,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,1,0,1,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,2,0,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,0,0,1,0,1,0,1,0,0,0,1,0,1,0,1,0,1,1},
    {1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,0,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,0,1,0,1,1},
    {1,0,1,0,0,0,0,0,0,0,0,0,1,0,1,0,1,0,0,0,0,0,1,0,0,0,0,0,1,0,0,0,1,0,1,0,0,2,1,0,1,0,1,2,0,0,1,0,1,0,0,0,0,0,0,0,1,0,0,0,0,0,0,0,0,0,1,0,0,0,1,0,1,0,1,0,1,0,0,2,0,0,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,1},
    {1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,0,1,0,1,0,1,1},
    {1,0,0,0,1,0,0,2,0,0,0,0,1,0,1,0,0,0,0,0,0,0,1,0,1,0,0,0,0,0,1,0,0,0,1,0,1,0,1,0,0,0,1,0,0,0,1,0,1,0,1,0,0,0,1,0,1,0,0,0,0,0,0,0,0,0,1,2,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,1,0,0,0,1,0,0,2,1,0,1,0,1,1},
    {1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,0,1,1},
    {1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,2,0,0,1,0,0,0,0,0,0,0,1,0,1,0,0,2,1,0,0,2,0,2,0,2,0,0,0,0,0,0,1,0,1,0,1,0,1,0,1,0,1,0,1,0,0,2,0,0,0,0,1,0,1,2,0,0,0,0,1,0,1,0,0,2,0,0,1,0,0,0,1,2,0,0,1,0,0,2,0,0,1,0,1,1},
    {1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,1},
    {1,0,1,0,0,0,1,0,1,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,0,0,0,2,1,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,0,0,0,0,1,2,0,0,1,0,1,0,1,0,0,0,1,2,0,0,1,0,0,0,1,0,0,0,1,0,1,2,0,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,0,2,1,1},
    {1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,1},
    {1,2,0,0,1,0,1,2,0,2,0,0,1,0,1,0,0,0,0,2,0,0,1,0,0,0,1,0,1,0,0,0,1,0,0,2,1,0,0,0,1,0,1,0,0,0,0,0,0,0,1,0,0,0,1,0,0,0,0,0,1,0,0,0,1,0,0,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,0,0,0,0,1,0,0,2,1,0,1,0,1,0,1,1},
    {1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,0,1,0,1,1},
    {1,0,0,0,1,0,0,2,0,0,1,0,1,0,0,2,0,0,1,0,0,0,0,0,1,0,0,0,0,2,0,0,1,0,1,2,0,0,0,0,0,2,0,0,0,0,0,0,0,0,1,0,0,0,1,0,0,0,0,0,1,0,1,2,0,0,1,0,1,0,1,0,0,0,0,0,1,0,0,2,0,0,0,0,0,0,1,0,0,0,1,0,1,0,1,0,1,0,1,1},
    {1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,0,1,1},
    {1,0,1,0,0,0,0,0,0,0,1,0,0,0,0,0,0,2,0,0,1,0,0,0,0,0,0,0,1,0,0,0,0,0,1,0,1,0,0,0,1,0,0,0,0,0,0,0,1,0,0,0,1,0,0,2,0,0,1,0,1,0,1,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,0,0,0,2,0,0,1,0,0,0,1,0,0,0,1,0,1,1},
    {1,0,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,1},
    {1,0,1,0,0,0,0,0,1,0,0,0,0,0,0,0,1,0,0,0,0,0,1,0,0,0,1,0,0,0,0,0,0,0,1,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,1,0,1,0,0,2,0,0,1,0,0,0,1,0,1,0,1,0,0,0,0,0,0,2,0,0,0,0,1,0,1,0,0,0,0,0,1,0,0,0,1,1},
    {1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,1},
    {1,0,1,0,0,0,1,2,0,0,1,0,0,0,1,0,1,0,1,0,0,0,0,0,1,0,0,0,0,0,0,0,0,2,1,0,0,0,1,0,0,0,1,0,1,0,1,0,1,0,0,0,1,0,0,0,1,0,1,2,0,0,1,0,0,0,0,2,1,0,0,0,0,2,1,0,1,0,0,0,0,0,1,0,0,0,1,0,1,0,1,0,0,0,1,0,0,0,1,1},
    {1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,0,1,0,1,0,1,1,1,1,1,0,1,1},
    {1,0,1,0,0,2,1,0,0,0,0,0,1,0,0,0,1,0,1,0,1,0,1,0,0,0,0,0,0,0,0,0,1,0,1,0,1,0,0,2,1,0,0,0,1,0,0,2,0,0,1,0,0,0,0,0,1,0,0,0,1,0,0,0,0,0,1,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,0,0,1,0,1,0,0,0,1,0,0,2,0,0,1,0,1,1},
    {1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,1},
    {1,0,1,0,1,0,1,0,0,2,0,0,0,0,1,0,1,2,0,0,1,2,0,0,1,0,0,2,0,0,0,0,1,0,0,0,1,0,0,2,1,0,0,0,1,0,0,0,0,0,1,0,1,0,0,0,1,0,0,0,0,0,1,0,0,0,1,0,0,0,0,0,1,0,1,0,1,0,0,0,1,0,0,0,1,2,0,0,1,0,1,0,0,0,1,0,0,0,1,1},
    {1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,1},
    {1,0,1,0,0,0,1,0,1,0,0,0,1,0,1,0,0,2,0,2,0,0,1,0,1,0,0,0,1,0,0,0,0,0,0,0,0,0,1,0,1,0,1,0,1,0,0,0,0,0,1,0,1,0,1,0,0,2,0,0,0,0,0,0,1,0,0,2,0,0,0,0,0,0,0,2,1,0,1,0,0,2,1,0,1,0,1,0,0,0,1,0,0,0,1,0,1,0,1,1},
    {1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,1},
    {1,2,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,0,0,0,0,0,0,1,0,1,0,1,0,0,0,1,0,0,0,1,0,0,0,0,2,1,0,0,0,0,0,1,0,1,0,1,0,0,0,0,0,0,0,1,0,0,0,0,2,1,0,0,2,1,0,0,0,0,0,1,0,1,2,0,0,1,1},
    {1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,1},
    {1,0,1,2,0,0,1,0,1,0,0,0,1,0,1,0,1,0,0,0,0,2,1,0,1,0,1,0,1,0,0,2,1,0,0,0,1,0,0,0,0,0,1,0,0,0,1,0,1,0,0,0,0,0,1,0,0,0,1,2,0,0,0,0,0,0,1,0,0,2,0,2,0,0,0,0,1,0,0,0,1,0,1,0,1,0,1,0,0,0,1,0,1,0,1,0,0,0,1,1},
    {1,1,1,0,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,1},
    {1,0,0,0,1,0,1,0,1,0,0,2,1,0,0,2,0,0,0,0,1,0,1,0,1,0,1,2,0,0,1,0,0,0,0,0,1,0,0,0,1,0,0,0,0,0,1,0,0,0,1,0,1,0,1,0,0,0,0,0,1,0,0,0,0,0,0,2,0,0,1,0,1,0,0,0,1,0,0,0,1,0,1,0,0,0,0,0,0,0,1,0,0,0,1,0,1,0,1,1},
    {1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,1},
    {1,2,0,0,1,0,0,0,1,0,1,0,1,0,0,0,0,0,1,0,0,0,0,0,1,0,0,2,1,2,0,0,0,2,0,0,0,0,1,0,0,0,0,0,1,2,0,2,0,0,0,0,1,0,0,2,0,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,0,2,0,0,0,0,0,2,0,0,0,0,0,0,1,2,0,2,1,1},
    {1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,0,1,1},
    {1,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,1,0,1,0,0,0,1,0,0,0,0,0,0,0,1,0,1,0,0,0,0,0,0,0,0,0,0,0,1,0,0,0,0,0,1,0,0,0,0,0,1,0,0,0,1,0,1,0,0,0,0,0,0,0,0,0,1,0,1,0,0,0,0,0,1,0,1,0,1,1},
    {1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,0,1,1},
    {1,0,1,0,1,0,0,0,1,0,1,0,0,0,0,2,0,2,0,0,1,0,1,0,1,0,0,0,0,2,1,0,0,0,0,0,1,0,1,0,0,0,1,0,0,2,0,0,1,0,0,0,0,0,1,0,0,0,1,0,0,0,0,0,0,0,1,0,0,0,0,0,0,0,0,2,1,0,0,0,1,0,0,0,1,2,0,0,1,0,1,0,1,0,0,0,1,0,1,1},
    {1,0,1,0,1,0,1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1,1,1,1,1,1,1,1},
    {1,0,1,0,1,0,1,0,0,0,1,0,0,0,0,0,1,0,1,0,0,0,1,2,0,0,1,0,0,0,1,0,0,0,0,0,0,2,0,2,0,0,1,0,0,0,1,0,0,0,0,2,0,0,1,0,0,2,0,0,1,0,0,0,0,2,0,0,1,0,0,0,1,0,0,0,1,0,1,0,0,0,1,0,1,0,1,0,1,0,1,0,1,0,0,0,0,0,1,1},
    {1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,0,1,1},
    {1,0,1,0,1,0,1,0,1,0,0,2,1,0,1,0,0,0,0,0,1,0,0,0,1,0,0,0,0,0,1,0,1,0,0,0,1,0,1,0,0,0,1,0,1,0,1,0,0,0,0,0,1,0,0,0,0,0,1,0,0,0,0,0,1,2,0,0,0,0,1,2,0,0,1,0,0,0,1,0,0,0,0,2,1,0,0,2,0,0,1,0,0,2,0,0,1,0,1,1},
    {1,0,1,0,1,0,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,0,1,0,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,1},
    {1,0,1,0,1,0,1,0,0,0,0,0,1,2,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,0,0,1,0,1,0,0,2,0,2,1,0,0,0,0,0,0,0,1,0,0,0,0,0,0,0,0,0,1,0,1,0,0,0,1,0,1,0,0,0,0,0,1,0,1,0,0,0,1,0,0,0,1,0,1,0,0,0,0,0,1,0,0,0,1,1},
    {1,0,1,0,1,0,1,1,1,1,1,1,1,0,1,0,1,0,1,0,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,1,1,1,1,1,1,0,1,0,1,1,1,1,1,0,1,1,1,1,1,1,1,0,1,1,1,0,1,1,1,0,1,0,1,1,1,1,1,1,1,1,1,0,1,1},
    {1,0,0,2,0,0,1,0,0,0,0,0,0,0,1,0,0,0,1,0,0,0,0,2,0,0,0,2,0,0,0,0,0,0,1,0,0,2,0,0,0,0,0,0,1,0,0,0,0,0,0,2,0,0,0,0,0,0,0,0,0,0,1,0,0,0,0,0,0,0,1,0,0,0,0,0,0,2,0,0,0,0,1,0,0,0,1,0,0,0,0,0,0,0,0,0,0,2,1,1},
    {1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,1},
    {1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,4,1,1},
};

//apuja: voit testata ratkaisujasi myös alla olevalla yksinkertaisemmalla labyrintilla 
//#define KORKEUS 7
//#define LEVEYS 7
/*int labyrintti[KORKEUS][LEVEYS] = {
                        {1,1,1,1,1,1,1},
                        {1,0,1,0,1,0,4},
                        {1,0,1,0,1,0,1},
                        {1,2,0,2,0,2,1},
                        {1,0,1,0,1,0,1},
                        {1,0,1,0,1,0,1},
                        {1,1,1,3,1,1,1}};
*/


// Labyrintti siirretään jaettuun muistiin, käytetään pointteria
int (*labyrintti)[LEVEYS] = nullptr;

// Jaetun muistin ja semafoorien ID:t
int labyrinttiShmId = -1;
int sijaintiShmId = -1;

// Semafoorit törmäyksen välttämiseen
sem_t *labyrinttiSem = nullptr;  // Labyrinttipääsyn semafori
sem_t *sijaintiSem = nullptr;    // Sijaintitaulukon semafori

// Sijaintiseuranta-rakenne törmäysten välttämiseksi
struct RottaSijainti {
    int ykoord;
    int xkoord;
    bool aktiivinen;  // Onko rotta aktiivinen labyrintissa
    int liikkujaLkm;  // Rottakohtainen liikkeiden laskuri
};

// Sijaintitaulukko jaettuun muistiin
RottaSijainti *rottaSijainnit = nullptr;

//===== TEHTÄVÄ 7 & 8: BOUNDED BUFFER =====
struct BoundedBuffer {
    char viestit[BUFFER_SIZE][256];
    int readIndex;
    int writeIndex;
    int count;
};

BoundedBuffer *buffer = nullptr;
int bufferShmId = -1;
sem_t *bufferMutex = nullptr;
sem_t *bufferEmpty = nullptr;  // Laskee tyhjiä paikkoja
sem_t *bufferFull = nullptr;   // Laskee täysiä paikkoja

//===== TEHTÄVÄ 5 & 6: SUSPEND-TOIMINNALLISUUS =====
pid_t lapsiprosessit[MAX_ROTAT];
int aktiivisetProsessit = 0;
pthread_t threadit[MAX_ROTAT];
bool threadAktiivinen[MAX_ROTAT] = {false};
pthread_mutex_t suspendMutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t suspendCond = PTHREAD_COND_INITIALIZER;
bool threadSuspended = false;

//===== TEHTÄVÄ 9: IPC UMPIKUJIEN JAKOON =====
// UmpikujaViesti määritellään myöhemmin (tarvitsee LiikkumisSuunta-enumin)
int msgQueueId = -1;

//===== TEHTÄVÄ 10: VÄISTÄMINEN & DEADLOCK-ESTO =====
struct KaytavaVaraus {
    int rottaId;
    int yAlku;
    int xAlku;
    int yLoppu;
    int xLoppu;
    bool varattu;
};

KaytavaVaraus *kaytavaVaraukset = nullptr;
int kaytavaShmId = -1;
sem_t *kaytavaSem = nullptr;

//karttasijainnin tallettamiseen käytettävä rakenne, luotaessa alustuu vasempaan alakulmaan
//HUOM! ykoordinaatti on peilikuva taulukon rivi-indeksiin
//PasiM: TODO, voisi yksinkertaistaa että ykoord olisi sama kuin rivi-indeksi
struct Sijainti {
    int ykoord {0};
    int xkoord {0};
};

//rotan liikkeen suunnan määrittelyyn käytettävä rakenne
//huom! suunnat ovat absoluuttisia kuin kompassissa
//UP -> ykoord++ (yindex--)
//DOWN -> ykoord-- (yindex++)
//LEFT -> xkoord--
//RIGHT -> xkoord++
//DEFAULT -> suunta tuntematon
enum LiikkumisSuunta {
    UP, DOWN, LEFT, RIGHT, DEFAULT
};

//tämän hetken toteutuksessa tämä on tarpeeton rakenne, voisi käyttää rotan omassa kartan ymmärryksen kasvatuksessa
enum Ristausve {
    WALL = 1,
    OPENING = 0
};

//===== TEHTÄVÄ 9: UMPIKUJAVIESTI-RAKENNE =====
struct UmpikujaViesti {
    long mtype;  // Viestin tyyppi (1 = umpikuja-ilmoitus)
    int rottaId;
    int ykoord;
    int xkoord;
    LiikkumisSuunta suunta;
};

//tämä rakenne on jokaisesta risteyksestä jokaiseen suuntaan omansa
//VINKKI: tutkituksi merkittyyn/merkittävään suuntaan ei rotta koskaan lähde enää tutkimaan ;)
struct Suunta {
    Ristausve jatkom; //tutkituille suunnille tämä on määritelty OPENING arvolle
    bool tutkittu {false}; //alkuarvona tutkimaton
};

//TÄRKEIN kaikista rakenteista, kertoo miten risteys on opittu juuri kyseisen rotan taholta
//tutkittavana - arvo kertoo minne suuntaan juuri tämä rotta viimeksi lähtenyt ko risteyksestä tutkimaan
struct Ristaus {
    Sijainti kartalla;
    Suunta up;
    Suunta down;
    Suunta left;
    Suunta right;
    LiikkumisSuunta tutkittavana = DEFAULT; //alkuarvo, kertoo while-silmukan alussa olevalle risteyskoodille että rotta tuli ensimmäistä kertaa ko risteykseen
};

//poikkeuksenheittämistä varten, ei käytössä tällä hetkellä
//PasiM, TODO: poikkeukset
struct Karttavirhe {
    int koodi {0};
    string msg;
};

//OPISKELIJA: lisää tarvittavat muut funktioesittelyt tähän niin koodin järjestykellä tiedostossa ei ole merkitystä
// Alustusfunktiot
void alustaJaettuMuisti();
void alustaSemaforit();
void alustaBoundedBuffer();
void alustaIPC();
void alustaKaytavaVaraukset();
void siivoa();

// Labyrinttifunktiot
Sijainti etsiKartasta(int kohde, int (*lab)[LEVEYS]);
Sijainti findBegin(int (*lab)[LEVEYS]);
bool tutkiUp(Sijainti nykysijainti, auto& reitti, LiikkumisSuunta prevDir, int (*lab)[LEVEYS]);
bool tutkiDown(Sijainti nykysijainti, auto& reitti, LiikkumisSuunta prevDir, int (*lab)[LEVEYS]);
bool tutkiLeft(Sijainti nykysijainti, auto& reitti, LiikkumisSuunta prevDir, int (*lab)[LEVEYS]);
bool tutkiRight(Sijainti nykysijainti, auto& reitti, LiikkumisSuunta prevDir, int (*lab)[LEVEYS]);
LiikkumisSuunta findNext(bool onkoRistaus, Sijainti nykysijainti, LiikkumisSuunta prevDir, auto& reitti, int (*lab)[LEVEYS]);

// Törmäyksen välttämisfunktiot
bool onkoTormays(Sijainti uusiSijainti, int rottaId);
void paivitaSijainti(Sijainti uusiSijainti, int rottaId);

// Bounded buffer -funktiot (tehtävä 7 & 8)
void lahetaViesti(const char* viesti);
void lueMuut();

// Suspend-funktiot (tehtävä 5 & 6)
void tallennaValokuva(int valokuvaNumero);
void* monitorThreadFunc(void* arg);

// IPC umpikuja-funktiot (tehtävä 9)
void ilmoitaUmpikuja(int rottaId, Sijainti sijainti, LiikkumisSuunta suunta);
bool onkoUmpikuja(Sijainti sijainti, LiikkumisSuunta suunta);

// Käytävävaraus-funktiot (tehtävä 10)
bool varaaKaytava(int rottaId, Sijainti alku, Sijainti loppu);
void vapautaKaytava(int rottaId);

// Rotan pääalgoritmi
//tämä on esittely aloitusalgoritmifunktiolle mitä siis kutsutaan oli kyseessä prosessi eli säietoteutus
//tällä hetkellä palauttaa kyseisen rotan liikkujen määrän labyrintin selvittämiseksi
//OPISKELIJA: yhtenä mielenkiintoisena haasteena voisi olla liikkujen määrän optimointi rottien yhteistyötä kehittämällä
int aloitaRotta(bool onProsessi, int rottaId, int (*lab)[LEVEYS]);

// Pthread wrapper
struct ThreadArgs {
    int rottaId;
    int (*labyrintti)[LEVEYS];
};
void* threadWrapper(void* arg);


// Alustaa jaetun muistin labyrintille ja sijaintitaulukolle
void alustaJaettuMuisti() {
    // Labyrintin jaettu muisti
    size_t labyrinttiKoko = sizeof(int) * KORKEUS * LEVEYS;
    labyrinttiShmId = shmget(IPC_PRIVATE, labyrinttiKoko, IPC_CREAT | S_IRUSR | S_IWUSR);
    if (labyrinttiShmId < 0) {
        cerr << "Virhe: Labyrintin jaetun muistin luonti epäonnistui!" << endl;
        exit(1);
    }

    // Liitä jaettu muisti
    labyrintti = (int (*)[LEVEYS])shmat(labyrinttiShmId, nullptr, 0);
    if (labyrintti == (void*)-1) {
        cerr << "Virhe: Jaetun muistin liittäminen epäonnistui!" << endl;
        exit(1);
    }

    // Kopioi alkuperäinen labyrintti jaettuun muistiin
    for (int y = 0; y < KORKEUS; y++) {
        for (int x = 0; x < LEVEYS; x++) {
            labyrintti[y][x] = labyrinttiAlku[y][x];
        }
    }

    // Sijaintitaulukon jaettu muisti
    size_t sijaintiKoko = sizeof(RottaSijainti) * MAX_ROTAT;
    sijaintiShmId = shmget(IPC_PRIVATE, sijaintiKoko, IPC_CREAT | S_IRUSR | S_IWUSR);
    if (sijaintiShmId < 0) {
        cerr << "Virhe: Sijaintitaulukon jaetun muistin luonti epäonnistui!" << endl;
        exit(1);
    }

    rottaSijainnit = (RottaSijainti*)shmat(sijaintiShmId, nullptr, 0);
    if (rottaSijainnit == (void*)-1) {
        cerr << "Virhe: Sijaintitaulukon liittäminen epäonnistui!" << endl;
        exit(1);
    }

    // Alusta sijaintitaulukko
    for (int i = 0; i < MAX_ROTAT; i++) {
        rottaSijainnit[i].ykoord = 0;
        rottaSijainnit[i].xkoord = 0;
        rottaSijainnit[i].aktiivinen = false;
        rottaSijainnit[i].liikkujaLkm = 0;
    }

    cout << "Jaettu muisti alustettu onnistuneesti." << endl;
}


// Alustaa semafoorit prosessien/säikeiden väliseen synkronointiin
void alustaSemaforit() {
    // Labyrintin semafori (nimellinen semafori prosesseja varten)
    labyrinttiSem = sem_open("/labyrintti_sem", O_CREAT, 0644, 1);
    if (labyrinttiSem == SEM_FAILED) {
        cerr << "Virhe: Labyrintin semaforin luonti epäonnistui!" << endl;
        exit(1);
    }

    // Sijaintitaulukon semafori
    sijaintiSem = sem_open("/sijainti_sem", O_CREAT, 0644, 1);
    if (sijaintiSem == SEM_FAILED) {
        cerr << "Virhe: Sijaintisemaforin luonti epäonnistui!" << endl;
        exit(1);
    }

    cout << "Semafoorit alustettu onnistuneesti." << endl;
}

//===== TEHTÄVÄ 7 & 8: BOUNDED BUFFER ALUSTUS =====
void alustaBoundedBuffer() {
    // Luo jaettu muisti bounded bufferille
    size_t bufferKoko = sizeof(BoundedBuffer);
    bufferShmId = shmget(IPC_PRIVATE, bufferKoko, IPC_CREAT | S_IRUSR | S_IWUSR);
    if (bufferShmId < 0) {
        cerr << "Virhe: Bounded bufferin jaetun muistin luonti epäonnistui!" << endl;
        exit(1);
    }

    buffer = (BoundedBuffer*)shmat(bufferShmId, nullptr, 0);
    if (buffer == (void*)-1) {
        cerr << "Virhe: Bounded bufferin liittäminen epäonnistui!" << endl;
        exit(1);
    }

    // Alusta buffer
    buffer->readIndex = 0;
    buffer->writeIndex = 0;
    buffer->count = 0;

    // Luo semafoorit
    bufferMutex = sem_open("/buffer_mutex", O_CREAT, 0644, 1);
    bufferEmpty = sem_open("/buffer_empty", O_CREAT, 0644, BUFFER_SIZE);
    bufferFull = sem_open("/buffer_full", O_CREAT, 0644, 0);

    if (bufferMutex == SEM_FAILED || bufferEmpty == SEM_FAILED || bufferFull == SEM_FAILED) {
        cerr << "Virhe: Bounded buffer -semafoorien luonti epäonnistui!" << endl;
        exit(1);
    }

    cout << "Bounded buffer alustettu onnistuneesti." << endl;
}

//===== TEHTÄVÄ 9: IPC ALUSTUS =====
void alustaIPC() {
    // Luo viestijono umpikuja-ilmoituksille
    key_t key = ftok(".", 'M');
    msgQueueId = msgget(key, IPC_CREAT | 0666);
    if (msgQueueId < 0) {
        cerr << "Virhe: Viestijonon luonti epäonnistui!" << endl;
        exit(1);
    }

    cout << "IPC viestijono alustettu onnistuneesti." << endl;
}

//===== TEHTÄVÄ 10: KÄYTÄVÄVARAUSTEN ALUSTUS =====
void alustaKaytavaVaraukset() {
    // Luo jaettu muisti käytävävarauksille
    size_t kaytavaKoko = sizeof(KaytavaVaraus) * MAX_ROTAT * 10;  // 10 varausta per rotta
    kaytavaShmId = shmget(IPC_PRIVATE, kaytavaKoko, IPC_CREAT | S_IRUSR | S_IWUSR);
    if (kaytavaShmId < 0) {
        cerr << "Virhe: Käytävävarausten jaetun muistin luonti epäonnistui!" << endl;
        exit(1);
    }

    kaytavaVaraukset = (KaytavaVaraus*)shmat(kaytavaShmId, nullptr, 0);
    if (kaytavaVaraukset == (void*)-1) {
        cerr << "Virhe: Käytävävarausten liittäminen epäonnistui!" << endl;
        exit(1);
    }

    // Alusta varaukset
    for (int i = 0; i < MAX_ROTAT * 10; i++) {
        kaytavaVaraukset[i].varattu = false;
    }

    // Luo semafori käytävävarauksille
    kaytavaSem = sem_open("/kaytava_sem", O_CREAT, 0644, 1);
    if (kaytavaSem == SEM_FAILED) {
        cerr << "Virhe: Käytäväsemaforin luonti epäonnistui!" << endl;
        exit(1);
    }

    cout << "Käytävävaraukset alustettu onnistuneesti." << endl;
}

// Vapauttaa kaikki resurssit
void siivoa() {
    // Irroita jaettu muisti
    if (labyrintti != nullptr) {
        shmdt(labyrintti);
    }
    if (rottaSijainnit != nullptr) {
        shmdt(rottaSijainnit);
    }
    if (buffer != nullptr) {
        shmdt(buffer);
    }
    if (kaytavaVaraukset != nullptr) {
        shmdt(kaytavaVaraukset);
    }

    // Poista jaetun muistin segmentit
    if (labyrinttiShmId >= 0) {
        shmctl(labyrinttiShmId, IPC_RMID, nullptr);
    }
    if (sijaintiShmId >= 0) {
        shmctl(sijaintiShmId, IPC_RMID, nullptr);
    }
    if (bufferShmId >= 0) {
        shmctl(bufferShmId, IPC_RMID, nullptr);
    }
    if (kaytavaShmId >= 0) {
        shmctl(kaytavaShmId, IPC_RMID, nullptr);
    }

    // Sulje ja poista semafoorit
    if (labyrinttiSem != nullptr) {
        sem_close(labyrinttiSem);
        sem_unlink("/labyrintti_sem");
    }
    if (sijaintiSem != nullptr) {
        sem_close(sijaintiSem);
        sem_unlink("/sijainti_sem");
    }
    if (bufferMutex != nullptr) {
        sem_close(bufferMutex);
        sem_unlink("/buffer_mutex");
    }
    if (bufferEmpty != nullptr) {
        sem_close(bufferEmpty);
        sem_unlink("/buffer_empty");
    }
    if (bufferFull != nullptr) {
        sem_close(bufferFull);
        sem_unlink("/buffer_full");
    }
    if (kaytavaSem != nullptr) {
        sem_close(kaytavaSem);
        sem_unlink("/kaytava_sem");
    }

    // Poista viestijono
    if (msgQueueId >= 0) {
        msgctl(msgQueueId, IPC_RMID, nullptr);
    }

    cout << "Resurssit vapautettu." << endl;
}



//Rotta-ohjelman algoritmimäärittelyt
//näitä kutsutaan-oli rinnakkaisuus mitä vain
//OPISKELIJA: kun siirrät labyrintin jaettuun muistiin, siihen osoittavaa pointteria varmaankin pitää kuljetella niihin funktioihin missä labyrinttia tutkitaan
//VINKKI: määrittele pointteri niin että olemassa olevissa algoritmeissa oleva koodi toimii sellaisenaan

//etsii kartasta jotain spesifistä, palauttaa sen koordinaatit
Sijainti etsiKartasta(int kohde, int (*lab)[LEVEYS]){
    Sijainti kartalla;
    for (int y = 0; y < KORKEUS; y++) {
        for (int x = 0; x < LEVEYS; x++){
            if (lab[y][x] == kohde) {
                kartalla.xkoord = x;
                kartalla.ykoord = KORKEUS-1-y;
                return kartalla;
            }
        }
    }
    return kartalla;
}

//etsitään labyrintin aloituskohta, merkitty 3:lla
Sijainti findBegin(int (*lab)[LEVEYS]){
    Sijainti alkusijainti;
    alkusijainti = etsiKartasta(3, lab);
    return alkusijainti;
}

//TÄRKEÄÄ: reitti on risteyspino - sen muutokset täytyy liikkua tiedonvälityksen mukana, siksi liikkuu viittaus siihen
//OPISKELIJA: rotan liikkumislogiikkaan ei (välttämättä) tarvitse kajota, ainoastaan päätöksentekoon risteyksiin liittyen
//OPISKELIJA: väistämislogiikan tekeminen voi olla poikkeus ylläolevaan
//OHJE: taulukon indeksit ja koordinaatit ovat y-suunnassa peilikuvana
//eli: ykoordinaatti alkaa alhaalta kasvaa ylöspäin, yindeksi alkaa ylhäältä kasvaa alaspäin
//OPISKLEIJA: käytä siis labyrinttia jaetusta muistista ja tee tarvittaessa siihen liittyvät muutokset

//tutkitaan mitä nykypaikan yläpuolella on, prevDir kertoo minkä suuntainen oli viimeisin kyseisen rotan liikku
bool tutkiUp(Sijainti nykysijainti, auto& reitti, LiikkumisSuunta prevDir, int (*lab)[LEVEYS]){
    int yindex = KORKEUS-1-nykysijainti.ykoord-1;
    if (yindex < 0) return false; //ulos kartalta - ei mahdollista
    if (lab[yindex][nykysijainti.xkoord] == 1) return false; //labyrintin seinä
    //tulossa uuteen ristaukseen, siihen siirrytään aina silmukan lopuksi nykytoteutuksessa
    if (lab[yindex][nykysijainti.xkoord] == 2 && prevDir != DOWN) {
        Ristaus ristaus;
        ristaus.kartalla.ykoord = nykysijainti.ykoord+1;
        ristaus.kartalla.xkoord = nykysijainti.xkoord;
        ristaus.down.tutkittu = true;
        ristaus.down.jatkom = OPENING;
        reitti.push_back(ristaus); //lisätään risteys pinon päällimmäiseksi
        return true;
    }
    return true;
}

//..alapuolella
bool tutkiDown(Sijainti nykysijainti, auto& reitti, LiikkumisSuunta prevDir, int (*lab)[LEVEYS]){
    int yindex = KORKEUS-1-nykysijainti.ykoord+1;
    if (yindex > KORKEUS-1) return false; //ulos kartalta - ei mahdollista
    if (lab[yindex][nykysijainti.xkoord] == 1) return false;
    //tulossa uuteen ristaukseen
    if (lab[yindex][nykysijainti.xkoord] == 2 && prevDir != UP){
        Ristaus ristaus;
        ristaus.kartalla.ykoord = nykysijainti.ykoord-1;
        ristaus.kartalla.xkoord = nykysijainti.xkoord;
        ristaus.up.tutkittu = true;
        ristaus.up.jatkom = OPENING;
        reitti.push_back(ristaus);
        return true;
    }
    return true;
}

//..vasemmalla
bool tutkiLeft(Sijainti nykysijainti, auto& reitti, LiikkumisSuunta prevDir, int (*lab)[LEVEYS]){
    int yindex = KORKEUS-1-nykysijainti.ykoord;
    int xindex = nykysijainti.xkoord-1;
    if (xindex < 0) return false; //ulos kartalta - ei mahdollista
    if (lab[yindex][xindex] == 1) return false;
    //tulossa uuteen ristaukseen
    if (lab[yindex][xindex] == 2 && prevDir != RIGHT){
        Ristaus ristaus;
        ristaus.kartalla.ykoord = nykysijainti.ykoord;
        ristaus.kartalla.xkoord = nykysijainti.xkoord-1;
        ristaus.right.tutkittu = true;
        ristaus.right.jatkom = OPENING;
        reitti.push_back(ristaus);
        return true;
    }
    return true;
}

//..oikealla
bool tutkiRight(Sijainti nykysijainti, auto& reitti, LiikkumisSuunta prevDir, int (*lab)[LEVEYS]){
    int yindex = KORKEUS-1-nykysijainti.ykoord;
    int xindex = nykysijainti.xkoord+1;
    if (xindex > LEVEYS) return false; //ulos kartalta - ei mahdollista
    if (lab[yindex][xindex] == 1) return false;
    //tulossa uuteen ristaukseen
    if (lab[yindex][xindex] == 2 && prevDir != LEFT){
        Ristaus ristaus;
        ristaus.kartalla.ykoord = nykysijainti.ykoord;
        ristaus.kartalla.xkoord = nykysijainti.xkoord+1;
        ristaus.left.tutkittu = true;
        ristaus.left.jatkom = OPENING;
        reitti.push_back(ristaus);
        return true;
    }
    return true;
}

//tämä funktio palauttaa aina seuraavan lähtösuunnan ilman lisäehtoja
//OPISKELIJA: älä muuta tätä funktiota suoraan vaan tee omille mahdollisille lisäehdoille oma(t) funktio(t) loogisesti oikeisiin paikkoihin
LiikkumisSuunta findNext(bool onkoRistaus, Sijainti nykysijainti, LiikkumisSuunta prevDir, auto& reitti, int (*lab)[LEVEYS]){
    if (!onkoRistaus) {
        if (tutkiLeft(nykysijainti, reitti, prevDir, lab) && prevDir != RIGHT){
            return LEFT;
        }
        if (tutkiUp(nykysijainti, reitti, prevDir, lab) && prevDir != DOWN){
            return UP;
        }
        if (tutkiDown(nykysijainti, reitti, prevDir, lab) && prevDir != UP){
            return DOWN;
        }
        if (tutkiRight(nykysijainti, reitti, prevDir, lab) && prevDir != LEFT){
            return RIGHT;
        }
        return DEFAULT; //UMPIKUJA - palaa viimeisimpään risteykseen returnin jälkeen
    }
    else if (onkoRistaus) {
        if (tutkiLeft(nykysijainti, reitti, prevDir, lab) && reitti.back().tutkittavana != LEFT && !reitti.back().left.tutkittu){
            return LEFT;
        }
        if (tutkiUp(nykysijainti, reitti, prevDir, lab) && reitti.back().tutkittavana != UP && !reitti.back().up.tutkittu){
            return UP;
        }
        if (tutkiDown(nykysijainti, reitti, prevDir, lab) && reitti.back().tutkittavana != DOWN && !reitti.back().down.tutkittu){
            return DOWN;
        }
        if (tutkiRight(nykysijainti, reitti, prevDir, lab) && reitti.back().tutkittavana != RIGHT && !reitti.back().right.tutkittu){
            return RIGHT;
        }
        return DEFAULT; //palatun ristauksen kaikki suunnat käyty,return jälkeen risteyksen voi poistaa pinosta ja palata sitä edelliseen risteykseen
    }
    return DEFAULT;
}

//näissä rotta liikkuu varsinaisesti eli sijainti päivitetään
Sijainti moveUp(Sijainti nykysijainti){
    nykysijainti.ykoord++;
    return nykysijainti;
}

Sijainti moveDown(Sijainti nykysijainti){
    nykysijainti.ykoord--;
    return nykysijainti;
}

Sijainti moveLeft(Sijainti nykysijainti){
    nykysijainti.xkoord--;
    return nykysijainti;
}

Sijainti moveRight(Sijainti nykysijainti){
    nykysijainti.xkoord++;
    return nykysijainti;
}

//PasiM TODO:jatkokehitys:
//toteuta funktiopointterivektorit
//funktiopointterivektorilla voi tiivistää koodia melkoisesti

//TÄRKEÄÄ
//risteyskoodi alapuolella, eli tämä ajetaan silmukan alussa kun ollaan jo risteyksessä (eli liikuttu siihen edellisen silmukan lopussa)
//OPISKELIJA: tästä kutsut tarvittavaan omaan lisättyyn logiikkaan (jos lisäehtoja/optimointia labyrintissa liikkumiselle)
//back() viittaa vektorin viimeisimpään lisättyyn alkioon (=pinon päälle)
//pop_back() poistaa viimeisimmän lisätyn alkion (=pinon päältä)
//tutkittavana - attribuutti kertoo (jää muistiin risteyksestä) minne suuntaan risteyksestä nyt lähdettiinkään
//palauttaa suunnan mihin risteyksestä lähdetään
LiikkumisSuunta doRistaus(Sijainti risteyssijainti, LiikkumisSuunta prevDir, auto& reitti, int (*lab)[LEVEYS]){
    LiikkumisSuunta nextDir;
    nextDir = findNext(true, risteyssijainti, prevDir, reitti, lab);
    //HUOM! päätös risteyksessä toimimisesta tehdään alla
    //OPISKELIJA: voit vaikuttaa päätöksentekoon, lisää oma toiminnallisuus omaan funktioonsa
    if (nextDir == LEFT) reitti.back().tutkittavana = LEFT;
    else if (nextDir == UP) reitti.back().tutkittavana = UP;
    else if (nextDir == RIGHT) reitti.back().tutkittavana = RIGHT;
    else if (nextDir == DOWN) reitti.back().tutkittavana = DOWN;
    else if (nextDir == DEFAULT) reitti.pop_back(); //kaikki suunnat oli jo tutkittu
    return nextDir; //kertoo eteenpäin miten päätettiin toimia risteyksessä
}

//===== TEHTÄVÄ 7 & 8: BOUNDED BUFFER FUNKTIOT =====
// Producer: Lähettää viestin bufferiin (parent/main-säie -> rotat)
void lahetaViesti(const char* viesti) {
    sem_wait(bufferEmpty);  // Odota tyhjää paikkaa
    sem_wait(bufferMutex);  // Lukitse buffer

    // Kirjoita viesti
    strncpy(buffer->viestit[buffer->writeIndex], viesti, 255);
    buffer->viestit[buffer->writeIndex][255] = '\0';
    buffer->writeIndex = (buffer->writeIndex + 1) % BUFFER_SIZE;
    buffer->count++;

    sem_post(bufferMutex);  // Vapauta lukitus
    sem_post(bufferFull);   // Ilmoita täydestä paikasta
}

// Consumer: Lukee viestit bufferista (rotat lukevat)
void lueMuut() {
    int luettu = 0;
    while (luettu < buffer->count && luettu < BUFFER_SIZE) {
        sem_wait(bufferFull);   // Odota täyttä paikkaa
        sem_wait(bufferMutex);  // Lukitse buffer

        if (buffer->count > 0) {
            // Älä tulosta, vain lue (consumer)
            buffer->readIndex = (buffer->readIndex + 1) % BUFFER_SIZE;
            buffer->count--;
        }

        sem_post(bufferMutex);  // Vapauta lukitus
        sem_post(bufferEmpty);  // Ilmoita tyhjästä paikasta
        luettu++;
    }
}

//===== TEHTÄVÄ 5 & 6: SUSPEND-FUNKTIOT =====
// Tallentaa valokuvan sijaintikartasta tiedostoon
void tallennaValokuva(int valokuvaNumero) {
    ofstream tiedosto("labyrintti_valokuvat.txt", ios::app);
    if (!tiedosto.is_open()) {
        cerr << "Virhe: Tiedoston avaus epäonnistui!" << endl;
        return;
    }

    tiedosto << "=== VALOKUVA " << valokuvaNumero << " ===" << endl;

    // Lukitse sijaintitaulukko
    sem_wait(sijaintiSem);

    // Tulosta rottien sijainnit
    for (int i = 0; i < MAX_ROTAT; i++) {
        if (rottaSijainnit[i].aktiivinen) {
            tiedosto << "Rotta " << i << ": ("
                     << rottaSijainnit[i].xkoord << ", "
                     << rottaSijainnit[i].ykoord << ")" << endl;
        }
    }

    sem_post(sijaintiSem);

    tiedosto << endl;  // Tyhjä rivi valokuvien väliin
    tiedosto.close();
}

// Monitor-threadi säikeiden suspend-toiminnallisuutta varten
void* monitorThreadFunc(void* arg) {
    int* rottienMaaraPtr = (int*)arg;
    int rottienMaara = *rottienMaaraPtr;
    int valokuvaNumero = 1;

    while (true) {
        usleep(SNAPSHOT_INTERVAL);

        // Tarkista onko kaikki rotat lopettanut
        sem_wait(sijaintiSem);
        int aktiivisia = 0;
        for (int i = 0; i < rottienMaara; i++) {
            if (rottaSijainnit[i].aktiivinen) {
                aktiivisia++;
            }
        }
        sem_post(sijaintiSem);

        if (aktiivisia == 0) {
            break;  // Kaikki rotat lopettaneet
        }

        // Suspend kaikki säikeet
        pthread_mutex_lock(&suspendMutex);
        threadSuspended = true;
        pthread_mutex_unlock(&suspendMutex);

        // Tallenna valokuva
        tallennaValokuva(valokuvaNumero++);

        // Jatka säikeitä
        pthread_mutex_lock(&suspendMutex);
        threadSuspended = false;
        pthread_cond_broadcast(&suspendCond);
        pthread_mutex_unlock(&suspendMutex);
    }

    return nullptr;
}

//===== TEHTÄVÄ 9: IPC UMPIKUJA-FUNKTIOT =====
// Ilmoittaa umpikujasta muille rotille
void ilmoitaUmpikuja(int rottaId, Sijainti sijainti, LiikkumisSuunta suunta) {
    UmpikujaViesti viesti;
    viesti.mtype = 1;
    viesti.rottaId = rottaId;
    viesti.ykoord = sijainti.ykoord;
    viesti.xkoord = sijainti.xkoord;
    viesti.suunta = suunta;

    msgsnd(msgQueueId, &viesti, sizeof(viesti) - sizeof(long), IPC_NOWAIT);
}

// Tarkistaa onko sijainti + suunta ilmoitettu umpikujaksi
bool onkoUmpikuja(Sijainti sijainti, LiikkumisSuunta suunta) {
    UmpikujaViesti viesti;

    // Kokeile lukea viestejä (ei-blokkaava)
    while (msgrcv(msgQueueId, &viesti, sizeof(viesti) - sizeof(long), 1, IPC_NOWAIT) > 0) {
        if (viesti.ykoord == sijainti.ykoord &&
            viesti.xkoord == sijainti.xkoord &&
            viesti.suunta == suunta) {
            return true;
        }
    }

    return false;
}

//===== TEHTÄVÄ 10: KÄYTÄVÄVARAUS-FUNKTIOT =====
// Varaa käytävän deadlock-eston kanssa
bool varaaKaytava(int rottaId, Sijainti alku, Sijainti loppu) {
    sem_wait(kaytavaSem);

    // Tarkista onko käytävä varattu
    for (int i = 0; i < MAX_ROTAT * 10; i++) {
        if (kaytavaVaraukset[i].varattu) {
            // Tarkista päällekkäisyys
            if ((kaytavaVaraukset[i].yAlku == alku.ykoord &&
                 kaytavaVaraukset[i].xAlku == alku.xkoord) ||
                (kaytavaVaraukset[i].yLoppu == loppu.ykoord &&
                 kaytavaVaraukset[i].xLoppu == loppu.xkoord)) {
                sem_post(kaytavaSem);
                return false;  // Käytävä varattu
            }
        }
    }

    // Varaa ensimmäinen vapaa paikka
    for (int i = 0; i < MAX_ROTAT * 10; i++) {
        if (!kaytavaVaraukset[i].varattu) {
            kaytavaVaraukset[i].rottaId = rottaId;
            kaytavaVaraukset[i].yAlku = alku.ykoord;
            kaytavaVaraukset[i].xAlku = alku.xkoord;
            kaytavaVaraukset[i].yLoppu = loppu.ykoord;
            kaytavaVaraukset[i].xLoppu = loppu.xkoord;
            kaytavaVaraukset[i].varattu = true;
            break;
        }
    }

    sem_post(kaytavaSem);
    return true;
}

// Vapauttaa rotan varaamat käytävät
void vapautaKaytava(int rottaId) {
    sem_wait(kaytavaSem);

    for (int i = 0; i < MAX_ROTAT * 10; i++) {
        if (kaytavaVaraukset[i].varattu && kaytavaVaraukset[i].rottaId == rottaId) {
            kaytavaVaraukset[i].varattu = false;
        }
    }

    sem_post(kaytavaSem);
}

// Tarkistaa onko uudessa sijainnissa jo toinen rotta
bool onkoTormays(Sijainti uusiSijainti, int rottaId) {
    sem_wait(sijaintiSem);  // Lukitse sijaintitaulukko

    bool tormays = false;
    for (int i = 0; i < MAX_ROTAT; i++) {
        if (i != rottaId && rottaSijainnit[i].aktiivinen) {
            if (rottaSijainnit[i].ykoord == uusiSijainti.ykoord &&
                rottaSijainnit[i].xkoord == uusiSijainti.xkoord) {
                tormays = true;
                break;
            }
        }
    }

    sem_post(sijaintiSem);  // Vapauta lukitus
    return tormays;
}

// Päivittää rotan sijainnin jaettuun muistiin
void paivitaSijainti(Sijainti uusiSijainti, int rottaId) {
    sem_wait(sijaintiSem);

    rottaSijainnit[rottaId].ykoord = uusiSijainti.ykoord;
    rottaSijainnit[rottaId].xkoord = uusiSijainti.xkoord;
    rottaSijainnit[rottaId].aktiivinen = true;

    sem_post(sijaintiSem);
}

/*
 * Tästä alkaa rotan matka labyrintissa - tätä kutsutaan niin prosessista kuin threadistä samalla tavalla
 * Pääsilmukka on yksi liikkumisvuoro: vuoro alkaa analysoinnista nykyisen sijainnin suhteen ja vuoro loppuu siirtymiseen uuteen sijaintiin
 */

//OPISKELIJA: erottele tarvittaessa koodi mitä ajetaan prosessitoteutuksessa ja mitä thread-toteutuksessa
//OPISKELIJA: tarvitset siihen komentoriviltä annettavan parametrin mitä kuljetat sinne minne sitä tarvitaan

//HUOM! olennaista on että kurssilla opeteltuja asioita on sovellettu (mahdollisimman yksinkertainen koodi toimii)
//Siis kutsu alla olevaa niin forkatusta lapsesta kuin luodusta threadistä!
//palauttaa yksittäisen rotan liikkujen määrän
//parametrina tässä siis voi/pitää antaa esimerkiksi että ollaanko prosessina vai threadinä liikkeellä
//kuljeta parametria/parametreja tarvittavissa paikoissa ohjelmassa
//ohjelman lopussa reitti vektorissa (käsitellään pinona) on oikean reitin risteykset ainoastaan
int aloitaRotta(bool onProsessi, int rottaId, int (*lab)[LEVEYS]){
    int liikkuCount = 0;
    vector<Ristaus> reitti; //pinona käytettävä rotan kulkema reitti (pinossa kuljetut risteykset)
    Sijainti rotanSijainti = findBegin(lab); //hae labyrintin alku

    // Alusta rotan sijainti jaettuun muistiin
    paivitaSijainti(rotanSijainti, rottaId);

    LiikkumisSuunta prevDir {DEFAULT}; //edellinen suunta:jottei kuljeta edestakaisin vahingossa
    LiikkumisSuunta nextDir {DEFAULT}; //seuraava suunta

    pid_t pid = getpid();
    cout << "Rotta " << rottaId << " (PID: " << pid << ") aloitti labyrintissa." << endl;

    //pyöri labyrintissa kunnes ulostulo on löytynyt
    while (lab[KORKEUS-1-rotanSijainti.ykoord][rotanSijainti.xkoord] != 4) {
        // TEHTÄVÄ 6: Tarkista thread suspend (vain säikeille)
        if (!onProsessi) {
            pthread_mutex_lock(&suspendMutex);
            while (threadSuspended) {
                pthread_cond_wait(&suspendCond, &suspendMutex);
            }
            pthread_mutex_unlock(&suspendMutex);
        }

        // TEHTÄVÄ 7 & 8: Lue bounded bufferista (aika ajoin)
        if (liikkuCount % 50 == 0) {
            lueMuut();
        }

        // Risteyksen käsittely
        if (lab[KORKEUS-1-rotanSijainti.ykoord][rotanSijainti.xkoord] == 2){
            nextDir = doRistaus(rotanSijainti, prevDir, reitti, lab);
        }
        else {
            nextDir = findNext(false, rotanSijainti, prevDir, reitti, lab);
        }

        // TEHTÄVÄ 9: Tarkista onko suunta umpikuja
        if (onkoUmpikuja(rotanSijainti, nextDir)) {
            nextDir = DEFAULT;  // Älä mene umpikujaan
        }

        // Siirtyminen uuteen sijaintiin
        Sijainti uusiSijainti = rotanSijainti;
        switch (nextDir) {
            case UP:
                uusiSijainti = moveUp(rotanSijainti);
                // TEHTÄVÄ 10: Varaa käytävä ennen liikkumista
                while (!varaaKaytava(rottaId, rotanSijainti, uusiSijainti)) {
                    usleep(50);  // Odota jos käytävä varattu
                }
                // Tarkista törmäys
                while (onkoTormays(uusiSijainti, rottaId)) {
                    usleep(100);  // Odota jos törmäys
                }
                rotanSijainti = uusiSijainti;
                prevDir = UP;
                break;
            case DOWN:
                uusiSijainti = moveDown(rotanSijainti);
                while (!varaaKaytava(rottaId, rotanSijainti, uusiSijainti)) {
                    usleep(50);
                }
                while (onkoTormays(uusiSijainti, rottaId)) {
                    usleep(100);
                }
                rotanSijainti = uusiSijainti;
                prevDir = DOWN;
                break;
            case LEFT:
                uusiSijainti = moveLeft(rotanSijainti);
                while (!varaaKaytava(rottaId, rotanSijainti, uusiSijainti)) {
                    usleep(50);
                }
                while (onkoTormays(uusiSijainti, rottaId)) {
                    usleep(100);
                }
                rotanSijainti = uusiSijainti;
                prevDir = LEFT;
                break;
            case RIGHT:
                uusiSijainti = moveRight(rotanSijainti);
                while (!varaaKaytava(rottaId, rotanSijainti, uusiSijainti)) {
                    usleep(50);
                }
                while (onkoTormays(uusiSijainti, rottaId)) {
                    usleep(100);
                }
                rotanSijainti = uusiSijainti;
                prevDir = RIGHT;
                break;
            case DEFAULT:
                // TEHTÄVÄ 9: Ilmoita umpikujasta
                if (reitti.size() > 0) {
                    ilmoitaUmpikuja(rottaId, rotanSijainti, reitti.back().tutkittavana);
                }
                cout << "Umpikuja: " << "Ruutu: " << rotanSijainti.ykoord << "," << rotanSijainti.xkoord << endl;
                rotanSijainti.ykoord = reitti.back().kartalla.ykoord;
                rotanSijainti.xkoord = reitti.back().kartalla.xkoord;
                cout << "Palattu: " << "Ruutu: " << rotanSijainti.ykoord << "," << rotanSijainti.xkoord << endl;
                switch (reitti.back().tutkittavana){
                    case UP:
                        reitti.back().up.tutkittu = true;
                        reitti.back().up.jatkom = OPENING;
                        break;
                    case DOWN:
                        reitti.back().down.tutkittu = true;
                        reitti.back().down.jatkom = OPENING;
                        break;
                    case LEFT:
                        reitti.back().left.tutkittu = true;
                        reitti.back().left.jatkom = OPENING;
                        break;
                    case RIGHT:
                        reitti.back().right.tutkittu = true;
                        reitti.back().right.jatkom = OPENING;
                        break;
                    default:
                    cout << "Ei pitäisi tapahtua! Joku ongelma jos tämä tulostus tulee!" << endl;
                        break;
                }
                break;
        }

        // TEHTÄVÄ 10: Vapauta vanha käytävävaraus
        vapautaKaytava(rottaId);

        // Päivitä sijainti jaettuun muistiin
        paivitaSijainti(rotanSijainti, rottaId);

        liikkuCount++;
        usleep(10);  // Rotan hengähdystauko
    }

    // Merkitse rotta epäaktiiviseksi
    sem_wait(sijaintiSem);
    rottaSijainnit[rottaId].aktiivinen = false;
    rottaSijainnit[rottaId].liikkujaLkm = liikkuCount;
    sem_post(sijaintiSem);

    cout << "Rotta " << rottaId << " (PID: " << pid << ") löysi ulostulon! Liikkeet: " << liikkuCount << endl;
    //ohjelman lopuksi palautetaan liikkeiden määrä rottakohtaisesti
    return liikkuCount;
}

//===== 13. PTHREAD WRAPPER =====
// Wrapper-funktio pthreadille
void* threadWrapper(void* arg) {
    ThreadArgs* args = (ThreadArgs*)arg;
    int liikkuCount = aloitaRotta(false, args->rottaId, args->labyrintti);

    // Palauta liikkeiden määrä
    int* tulos = new int;
    *tulos = liikkuCount;
    return (void*)tulos;
}

//OPISKELIJA: nykyinen main on näin yksinkertainen, tästä pitää muokata se rinnakkaisuuden pohja
int main(int argc, char* argv[]) {
    // Tarkista komentoriviparametrit
    if (argc != 3) {
        cerr << "Käyttö: " << argv[0] << " <prosessit|threadit> <rottien_määrä>" << endl;
        cerr << "Esim: " << argv[0] << " prosessit 5" << endl;
        cerr << "      " << argv[0] << " threadit 3" << endl;
        return 1;
    }

    // Jäsennetään parametrit
    string suoritusTapa = argv[1];
    int rottienMaara = atoi(argv[2]);

    // Validoi parametrit
    if (suoritusTapa != "prosessit" && suoritusTapa != "threadit") {
        cerr << "Virhe: Ensimmäisen parametrin tulee olla 'prosessit' tai 'threadit'" << endl;
        return 1;
    }

    if (rottienMaara < 1 || rottienMaara > MAX_ROTAT) {
        cerr << "Virhe: Rottien määrän tulee olla 1-" << MAX_ROTAT << endl;
        return 1;
    }

    cout << "=== LABYRINTTIROTTA-SIMULAATIO ===" << endl;
    cout << "Suoritustapa: " << suoritusTapa << endl;
    cout << "Rottien määrä: " << rottienMaara << endl;
    cout << "Labyrintin koko: " << KORKEUS << "x" << LEVEYS << endl;
    cout << "===================================" << endl << endl;

    // Alusta jaettu muisti ja semafoorit
    alustaJaettuMuisti();
    alustaSemaforit();
    alustaBoundedBuffer();  // TEHTÄVÄ 7 & 8
    alustaIPC();            // TEHTÄVÄ 9
    alustaKaytavaVaraukset();  // TEHTÄVÄ 10

    // Suorita joko prosesseilla tai threadeilla
    if (suoritusTapa == "prosessit") {
        cout << "Aloitetaan " << rottienMaara << " rottaa prosesseina..." << endl << endl;

        // Luo prosessit fork():lla ja tallenna PID:t
        for (int i = 0; i < rottienMaara; i++) {
            pid_t pid = fork();

            if (pid < 0) {
                cerr << "Virhe: fork() epäonnistui!" << endl;
                siivoa();
                return 1;
            }
            else if (pid == 0) {
                // Lapsiprosessi
                aloitaRotta(true, i, labyrintti);
                exit(0);  // Lapsiprosessi lopettaa
            }
            else {
                // Parent: tallenna lapsen PID
                lapsiprosessit[aktiivisetProsessit++] = pid;
            }
        }

        // TEHTÄVÄ 5: Parent-prosessi jäädyttää lapset ja ottaa valokuvia
        int valokuvaNumero = 1;
        int jäädytyskierros = 0;
        const int maxJäädytykset = 5;  // Otetaan max 5 valokuvaa

        while (jäädytyskierros < maxJäädytykset) {
            usleep(SNAPSHOT_INTERVAL);

            // Tarkista onko kaikki lapset lopettanut
            int lopettaneita = 0;
            for (int i = 0; i < aktiivisetProsessit; i++) {
                int status;
                pid_t result = waitpid(lapsiprosessit[i], &status, WNOHANG);
                if (result > 0) {
                    lopettaneita++;
                }
            }

            if (lopettaneita == aktiivisetProsessit) {
                break;  // Kaikki lopettaneet
            }

            // Jäädytä kaikki lapsiprosessit
            for (int i = 0; i < aktiivisetProsessit; i++) {
                kill(lapsiprosessit[i], SIGSTOP);
            }

            // Tallenna valokuva
            tallennaValokuva(valokuvaNumero++);

            // TEHTÄVÄ 7: Lähetä viesti bounded bufferiin
            char viesti[256];
            snprintf(viesti, sizeof(viesti), "Valokuva %d otettu", valokuvaNumero - 1);
            lahetaViesti(viesti);

            // Jatka kaikkien lapsiprosessien toimintaa
            for (int i = 0; i < aktiivisetProsessit; i++) {
                kill(lapsiprosessit[i], SIGCONT);
            }

            jäädytyskierros++;
        }

        // Odota kaikkien lapsiprosessien päättymistä
        for (int i = 0; i < aktiivisetProsessit; i++) {
            waitpid(lapsiprosessit[i], nullptr, 0);
        }

    }
    else {  // threadit
        cout << "Aloitetaan " << rottienMaara << " rottaa threadeina..." << endl << endl;

        ThreadArgs args[MAX_ROTAT];

        // Luo threadit
        for (int i = 0; i < rottienMaara; i++) {
            args[i].rottaId = i;
            args[i].labyrintti = labyrintti;
            threadAktiivinen[i] = true;

            if (pthread_create(&threadit[i], nullptr, threadWrapper, &args[i]) != 0) {
                cerr << "Virhe: pthread_create() epäonnistui!" << endl;
                siivoa();
                return 1;
            }
        }

        // TEHTÄVÄ 6: Luo monitor-threadi suspend-toiminnallisuutta varten
        pthread_t monitorThread;
        if (pthread_create(&monitorThread, nullptr, monitorThreadFunc, &rottienMaara) != 0) {
            cerr << "Virhe: Monitor-threadin luonti epäonnistui!" << endl;
        }

        // TEHTÄVÄ 8: Lähetä viestejä bounded bufferiin aika ajoin
        int viestienMaara = 0;
        while (viestienMaara < 3) {
            usleep(SNAPSHOT_INTERVAL / 2);

            // Tarkista onko kaikki rotat lopettanut
            sem_wait(sijaintiSem);
            int aktiivisia = 0;
            for (int i = 0; i < rottienMaara; i++) {
                if (rottaSijainnit[i].aktiivinen) {
                    aktiivisia++;
                }
            }
            sem_post(sijaintiSem);

            if (aktiivisia == 0) {
                break;
            }

            // Lähetä viesti
            char viesti[256];
            snprintf(viesti, sizeof(viesti), "Tervehdys rotille (viesti %d)", viestienMaara + 1);
            lahetaViesti(viesti);
            viestienMaara++;
        }

        // Odota monitor-threadin päättymistä
        pthread_join(monitorThread, nullptr);

        // Odota kaikkien threadien päättymistä
        for (int i = 0; i < rottienMaara; i++) {
            void* tulos;
            pthread_join(threadit[i], &tulos);
            if (tulos != nullptr) {
                delete (int*)tulos;
            }
        }
    }

    // Tulostetaan tilastot
    cout << endl << "===================================" << endl;
    cout << "=== KAIKKI ROTAT ULKONA! ===" << endl;
    cout << "===================================" << endl << endl;

    cout << "Tilastot:" << endl;
    int kaikkiLiikkeet = 0;
    for (int i = 0; i < rottienMaara; i++) {
        cout << "  Rotta " << i << ": " << rottaSijainnit[i].liikkujaLkm << " liikettä" << endl;
        kaikkiLiikkeet += rottaSijainnit[i].liikkujaLkm;
    }

    cout << endl << "Kokonaisliikemäärä: " << kaikkiLiikkeet << endl;
    if (rottienMaara > 0) {
        cout << "Keskiarvo per rotta: " << (double)kaikkiLiikkeet / rottienMaara << endl;
    }

    // Siivotaan resurssit
    cout << endl;
    siivoa();

    cout << endl << "Ohjelma päättyi onnistuneesti." << endl;
    return 0;
}